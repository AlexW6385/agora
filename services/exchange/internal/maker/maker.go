package maker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// leaderLock is the Postgres advisory lock key that lets only one exchange
// replica run the maker at a time.
const leaderLock = 0x6167_6f72_616d_6b72 // "agoramkr"

var quotesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "exchange_maker_quotes_total", Help: "Maker ladder changes, by action (placed, cancelled).",
}, []string{"action"})

// Maker keeps the LMSR ladder on every open, platform-published market.
type Maker struct {
	repo   *repository.Repository
	cfg    Config
	funded map[string]bool  // markets whose subsidy grant is done
	seen   map[string]int64 // market -> next_seq when its ladder was last right
}

func New(repo *repository.Repository, cfg Config) *Maker {
	return &Maker{repo: repo, cfg: cfg, funded: map[string]bool{}, seen: map[string]int64{}}
}

// Run makes a pass every interval while this replica holds the leader lock.
// The lock lives on one pooled connection: if the replica dies, Postgres
// releases it and another replica's maker takes over.
func (m *Maker) Run(ctx context.Context, interval time.Duration) {
	for ctx.Err() == nil {
		if err := m.lead(ctx, interval); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "maker", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * interval):
		}
	}
}

func (m *Maker) lead(ctx context.Context, interval time.Duration) error {
	conn, err := m.repo.DB().Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var leader bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, int64(leaderLock)).Scan(&leader); err != nil || !leader {
		return err // another replica leads
	}
	defer conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, int64(leaderLock)) //nolint:errcheck
	if _, err := m.repo.OpenAccount(ctx, repository.MakerID, 0); err != nil {
		return err
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if err := conn.Ping(ctx); err != nil {
			return err // lost the lock's connection: stop leading
		}
		if err := m.Pass(ctx); err != nil {
			slog.ErrorContext(ctx, "maker pass", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Pass brings every market's ladder in line with the maker's position.
func (m *Maker) Pass(ctx context.Context) error {
	books, err := m.repo.MakerBooks(ctx)
	if err != nil {
		return err
	}
	open := map[string]bool{}
	for _, b := range books {
		open[b.MarketID] = true
		if m.seen[b.MarketID] == b.NextSeq {
			continue // nothing traded or rested since the ladder was last right
		}
		if err := m.quote(ctx, b.MarketID); err != nil {
			slog.WarnContext(ctx, "maker quote", "market", b.MarketID, "error", err)
			continue
		}
		m.seen[b.MarketID] = b.NextSeq
	}
	for id := range m.seen { // forget closed markets
		if !open[id] {
			delete(m.seen, id)
			delete(m.funded, id)
		}
	}
	return nil
}

type key struct {
	kind  matching.Kind
	price int64
}

func (m *Maker) quote(ctx context.Context, market string) error {
	if !m.funded[market] {
		// The platform's liquidity subsidy for this market, issued by the
		// treasury once (the grants table makes it idempotent).
		if _, err := m.repo.Grant(ctx, "maker_subsidy", market, repository.MakerID, m.cfg.Budget()); err != nil {
			return err
		}
		m.funded[market] = true
	}
	yes, no, err := m.repo.PositionIn(ctx, repository.MakerID, market)
	if err != nil {
		return err
	}
	want := map[key]int64{}
	for _, q := range m.cfg.Ladder(no - yes) {
		want[key{q.Kind, q.Price}] += q.Quantity
	}
	have, err := m.repo.OpenOrdersIn(ctx, repository.MakerID, market)
	if err != nil {
		return err
	}
	for _, o := range have {
		k := key{o.Kind, o.LimitPrice}
		if want[k] == o.Remaining {
			delete(want, k) // already quoted
			continue
		}
		if _, err := m.repo.CancelOrder(ctx, repository.MakerID, o.ID); err != nil {
			return err
		}
		quotesTotal.WithLabelValues("cancelled").Inc()
	}
	for k, qty := range want {
		_, _, _, err := m.repo.PlaceOrder(ctx, repository.PlaceInput{
			AgentID: repository.MakerID, ClientOrderID: "mk-" + uuid.NewString(), MarketID: market,
			Kind: k.kind, LimitPrice: k.price, Quantity: qty,
		}, repository.Limits{})
		switch {
		case errors.Is(err, repository.ErrMarketNotOpen):
			return nil // closed meanwhile
		case err != nil:
			return err
		}
		quotesTotal.WithLabelValues("placed").Inc()
	}
	return nil
}
