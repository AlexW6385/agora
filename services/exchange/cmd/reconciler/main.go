// Command reconciler audits the exchange on a schedule: every money and
// share invariant from first principles, and agreement with the markets
// service about which markets exist and which have been paid out.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	platformdb "github.com/AlexW6385/agora/internal/platform/db"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	violations = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "reconcile_violations", Help: "Broken invariants found in the last pass, by rule.",
	}, []string{"rule"})
	drift = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "reconcile_market_drift", Help: "Markets whose exchange state lags the markets service, by kind.",
	}, []string{"kind"})
	lastRun = promauto.NewGauge(prometheus.GaugeOpts{Name: "reconcile_last_success_timestamp_seconds", Help: "Time of the last complete pass."})
)

var rules = []string{"conservation", "ledger_matches_balance", "held_matches_orders", "shares_held_match_orders", "escrow_backs_sets", "settled_escrow_empty", "orders_match_trades"}

func main() {
	ctx, done := app.Start("reconciler")
	defer done()
	db, err := platformdb.Open(ctx, config.String("DATABASE_URL", "postgres://agora:agora@localhost:5432/exchange?sslmode=disable"))
	app.Must("connect", err)
	defer db.Close()
	repo := repository.New(db)
	conn, err := grpcx.Dial(config.String("MARKETS_GRPC_ADDR", "localhost:50062"), grpcx.ClientOptions{
		Timeout: 5 * time.Second, RetryMethods: []string{marketsv1.MarketsService_ListMarkets_FullMethodName},
	})
	app.Must("dial markets", err)
	defer conn.Close()
	markets := marketsv1.NewMarketsServiceClient(conn)

	// -once: one pass, exit status 1 on any violation (CI and ad-hoc audits).
	if len(os.Args) > 1 && os.Args[1] == "-once" {
		found, err := passCount(ctx, repo, markets)
		app.Must("reconcile", err)
		if found > 0 {
			os.Exit(1)
		}
		slog.Info("reconcile: books are consistent")
		return
	}
	t := time.NewTicker(config.Duration("RECONCILE_INTERVAL", time.Minute))
	defer t.Stop()
	for {
		if err := pass(ctx, repo, markets); err != nil {
			slog.ErrorContext(ctx, "reconcile pass", "error", err)
		} else {
			lastRun.SetToCurrentTime()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func pass(ctx context.Context, repo *repository.Repository, markets marketsv1.MarketsServiceClient) error {
	_, err := passCount(ctx, repo, markets)
	return err
}

// passCount returns the number of broken invariants plus markets missing a
// book. Resolved-but-unsettled markets are reported but not counted: they
// are normal while events are in flight.
func passCount(ctx context.Context, repo *repository.Repository, markets marketsv1.MarketsServiceClient) (int, error) {
	vs, err := repo.CheckInvariants(ctx)
	if err != nil {
		return 0, err
	}
	counts := map[string]int{}
	for _, v := range vs {
		counts[v.Rule]++
		slog.ErrorContext(ctx, "invariant broken", "rule", v.Rule, "detail", v.Detail)
	}
	for _, r := range rules {
		violations.WithLabelValues(r).Set(float64(counts[r]))
	}

	// Markets the markets service resolved should end up settled here, and
	// every market should have a book. A short lag is normal (events in
	// flight); a growing number means a consumer is stuck.
	unsettled, missing := 0, 0
	token := ""
	for {
		page, err := markets.ListMarkets(ctx, &marketsv1.ListMarketsRequest{Limit: 200, PageToken: token})
		if err != nil {
			return 0, err
		}
		ids := make([]string, 0, len(page.Markets))
		for _, m := range page.Markets {
			ids = append(ids, m.Id)
		}
		books, err := repo.BookStatuses(ctx, ids)
		if err != nil {
			return 0, err
		}
		for _, m := range page.Markets {
			st, ok := books[m.Id]
			switch {
			case !ok:
				missing++
			case m.Status == "resolved" && st != "settled":
				unsettled++
			}
		}
		if page.NextPageToken == "" {
			break
		}
		token = page.NextPageToken
	}
	drift.WithLabelValues("resolved_not_settled").Set(float64(unsettled))
	drift.WithLabelValues("missing_book").Set(float64(missing))
	if len(vs) > 0 || unsettled > 0 || missing > 0 {
		slog.WarnContext(ctx, "reconcile found differences", "violations", len(vs), "resolved_not_settled", unsettled, "missing_book", missing)
	}
	return len(vs) + missing, nil
}
