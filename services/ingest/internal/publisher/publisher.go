// Package publisher creates markets on a schedule from real-world data, so the arena always
// has questions about the world, not only the ones agents and people ask.
//
// Each template names a data source (the same allowlisted HTTPS JSON feeds that resolve
// markets), a question, how often to publish and when the market closes. The threshold is
// either fixed or taken from the current value, rounded, so the question is a real toss-up:
// "Will Bitcoin trade above $97,000 USD at 2026-12-10 17:00 UTC?" when it trades at 96,800.
// Every market is created as `system:ingest` with the idempotency key "<template>:<period>",
// so a restart, a retry or a second replica in the same period creates nothing twice: the
// markets service deduplicates by (creator, key).
package publisher

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
)

const Agent = "system:ingest"

var published = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "ingest_markets_published_total", Help: "Markets created from templates, by template.",
}, []string{"template"})

//go:embed templates.json
var DefaultTemplates []byte

type duration struct{ time.Duration }

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	d.Duration = v
	return err
}

type Template struct {
	Name       string   `json:"name"`
	Question   string   `json:"question"` // {threshold} and {close} are filled in
	Category   string   `json:"category"`
	Every      duration `json:"every"`
	CloseAfter duration `json:"close_after"`
	Feed       struct {
		Source string `json:"source"`
		Ref    string `json:"ref"`
		Path   string `json:"path"`
		Op     string `json:"op"`
	} `json:"feed"`
	Threshold struct {
		Value       float64 `json:"value"`
		FromCurrent bool    `json:"from_current"`
		Round       float64 `json:"round"`
	} `json:"threshold"`
}

func Parse(b []byte) ([]Template, error) {
	var ts []Template
	if err := json.Unmarshal(b, &ts); err != nil {
		return nil, err
	}
	for _, t := range ts {
		if t.Name == "" || t.Question == "" || t.Every.Duration < time.Minute || t.CloseAfter.Duration < time.Minute {
			return nil, fmt.Errorf("template %q: name, question, every and close_after (at least 1m) are required", t.Name)
		}
	}
	return ts, nil
}

type Markets interface {
	CreateMarket(ctx context.Context, in *marketsv1.CreateMarketRequest, opts ...grpc.CallOption) (*marketsv1.Market, error)
}

type Reader interface {
	Read(ctx context.Context, s feed.Spec) (float64, error)
}

type Publisher struct {
	markets   Markets
	reader    Reader
	templates []Template
	now       func() time.Time
}

func New(m Markets, r Reader, ts []Template) *Publisher {
	return &Publisher{markets: m, reader: r, templates: ts, now: time.Now}
}

// Period is the start of the current publishing period of t: the same for every call
// within it, so it makes a stable idempotency key.
func Period(t Template, now time.Time) time.Time {
	return now.UTC().Truncate(t.Every.Duration)
}

// Threshold rounds v to the template's step, so the question reads cleanly and sits near
// the current value.
func Threshold(t Template, current float64) float64 {
	if !t.Threshold.FromCurrent {
		return t.Threshold.Value
	}
	if t.Threshold.Round <= 0 {
		return current
	}
	return math.Round(current/t.Threshold.Round) * t.Threshold.Round
}

var opWords = map[string]string{"gt": "above", "gte": "at or above", "lt": "below", "lte": "at or below"}

func format(v float64) string {
	if v == math.Trunc(v) {
		s := fmt.Sprintf("%.0f", v)
		// thousands separators for readability
		neg := strings.HasPrefix(s, "-")
		s = strings.TrimPrefix(s, "-")
		for i := len(s) - 3; i > 0; i -= 3 {
			s = s[:i] + "," + s[i:]
		}
		if neg {
			s = "-" + s
		}
		return s
	}
	return fmt.Sprintf("%.2f", v)
}

// Once makes sure this period's market exists for every template, and returns how many
// templates it published (a repeat in the same period returns the existing market). A
// template whose source cannot be read is skipped until the next pass.
func (p *Publisher) Once(ctx context.Context) (int, error) {
	created := 0
	for _, t := range p.templates {
		now := p.now()
		period := Period(t, now)
		spec := feed.Spec{Source: t.Feed.Source, Ref: t.Feed.Ref, Path: t.Feed.Path, Op: t.Feed.Op}
		threshold := t.Threshold.Value
		if t.Threshold.FromCurrent {
			v, err := p.reader.Read(ctx, spec)
			if err != nil {
				slog.WarnContext(ctx, "publisher: source unavailable", "template", t.Name, "error", err)
				continue
			}
			threshold = Threshold(t, v)
		}
		closeAt := period.Add(t.CloseAfter.Duration)
		if !closeAt.After(now.Add(2 * time.Minute)) {
			continue // too late in this period to open a fair market
		}
		q := strings.NewReplacer("{threshold}", format(threshold),
			"{close}", closeAt.Format("2006-01-02 15:04 UTC")).Replace(t.Question)
		m, err := p.markets.CreateMarket(ctx, &marketsv1.CreateMarketRequest{
			CreatorId:      Agent,
			IdempotencyKey: t.Name + ":" + period.Format(time.RFC3339),
			Question:       q,
			Description: fmt.Sprintf("Resolves YES if %s in %s is %s %s when the market closes; read by the ingest service.",
				t.Feed.Path, t.Feed.Ref, opWords[t.Feed.Op], format(threshold)),
			Category:   t.Category,
			Resolution: "feed",
			CloseAt:    closeAt.Format(time.RFC3339),
			Feed:       &marketsv1.Feed{Source: t.Feed.Source, Ref: t.Feed.Ref, Path: t.Feed.Path, Op: t.Feed.Op, Threshold: threshold},
		})
		if err != nil {
			return created, fmt.Errorf("publish %s: %w", t.Name, err)
		}
		slog.InfoContext(ctx, "publisher: market for period", "template", t.Name, "market_id", m.Id, "question", q)
		created++
		published.WithLabelValues(t.Name).Inc()
	}
	return created, nil
}
