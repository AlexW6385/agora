// Package resolver finds closed feed markets, reads their data and proposes
// the outcome to the markets service as the ingest identity.
package resolver

import (
	"context"
	"errors"
	"log/slog"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const Agent = "system:ingest"

var resolutions = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "ingest_resolutions_total", Help: "Feed market resolution attempts, by result.",
}, []string{"result"})

type Markets interface {
	ListMarkets(ctx context.Context, in *marketsv1.ListMarketsRequest, opts ...grpc.CallOption) (*marketsv1.ListMarketsResponse, error)
	ProposeOutcome(ctx context.Context, in *marketsv1.ProposeOutcomeRequest, opts ...grpc.CallOption) (*marketsv1.Market, error)
}

type Reader interface {
	Read(ctx context.Context, s feed.Spec) (float64, error)
}

type Resolver struct {
	markets  Markets
	reader   Reader
	attempts int
	backoff  time.Duration
}

func New(m Markets, r Reader, attempts int, backoff time.Duration) *Resolver {
	if attempts <= 0 {
		attempts = 3
	}
	return &Resolver{markets: m, reader: r, attempts: attempts, backoff: backoff}
}

// Once resolves every closed feed market it can. A market whose data cannot
// be read stays closed and is tried again next pass; the markets service
// resolves it INVALID if that goes on past its proposal timeout. A market
// whose spec can never work (host not allowed, path missing) is resolved
// INVALID right away.
func (r *Resolver) Once(ctx context.Context) (int, error) {
	resolved := 0
	token := ""
	for {
		page, err := r.markets.ListMarkets(ctx, &marketsv1.ListMarketsRequest{Status: "closed", Limit: 200, PageToken: token})
		if err != nil {
			return resolved, err
		}
		for _, m := range page.Markets {
			if m.Resolution != "feed" || m.Feed == nil {
				continue
			}
			outcome, err := r.decide(ctx, m)
			if err != nil {
				resolutions.WithLabelValues("unavailable").Inc()
				slog.WarnContext(ctx, "feed unavailable", "market_id", m.Id, "error", err)
				continue
			}
			_, err = r.markets.ProposeOutcome(ctx, &marketsv1.ProposeOutcomeRequest{MarketId: m.Id, AgentId: Agent, Outcome: outcome})
			if status.Code(err) == codes.FailedPrecondition {
				continue // resolved by another replica
			}
			if err != nil {
				return resolved, err
			}
			resolutions.WithLabelValues(outcome).Inc()
			resolved++
		}
		if page.NextPageToken == "" {
			return resolved, nil
		}
		token = page.NextPageToken
	}
}

func (r *Resolver) decide(ctx context.Context, m *marketsv1.Market) (string, error) {
	spec := feed.Spec{Source: m.Feed.Source, Ref: m.Feed.Ref, Path: m.Feed.Path, Op: m.Feed.Op, Threshold: m.Feed.Threshold}
	var err error
	wait := r.backoff
	for i := 0; i < r.attempts; i++ {
		var v float64
		v, err = r.reader.Read(ctx, spec)
		if err == nil {
			return feed.Outcome(v, spec.Op, spec.Threshold)
		}
		if !feed.Retryable(err) {
			slog.WarnContext(ctx, "feed can never resolve; resolving INVALID", "market_id", m.Id, "error", err)
			return "INVALID", nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(wait):
		}
		wait *= 2
	}
	return "", errors.Join(errors.New("feed unavailable after retries"), err)
}
