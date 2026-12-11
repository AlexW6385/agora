// Package projector folds exchange events into per-agent statistics:
// holdings and cash per market from every trade, then profit and Brier score
// when the market settles. Each event is applied exactly once (inbox).
package projector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/inbox"
	platformkafka "github.com/AlexW6385/agora/internal/platform/kafka"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type Projector struct{ db *pgxpool.Pool }

func New(db *pgxpool.Pool) *Projector { return &Projector{db: db} }

func (p *Projector) Handle(ctx context.Context, msg kafka.Message) error {
	env, err := events.Decode(msg.Value)
	if err != nil {
		return fmt.Errorf("decode: %v: %w", err, platformkafka.ErrPermanent)
	}
	return p.Apply(ctx, env)
}

// Apply processes one event envelope; duplicates are ignored.
func (p *Projector) Apply(ctx context.Context, env events.Envelope) error {
	switch env.EventType {
	case events.TradeExecuted:
		var t events.Trade
		if err := json.Unmarshal(env.Data, &t); err != nil {
			return fmt.Errorf("decode trade: %v: %w", err, platformkafka.ErrPermanent)
		}
		_, err := inbox.Process(ctx, p.db, env.EventID, func(tx pgx.Tx) error { return applyTrade(ctx, tx, t) })
		return err
	case events.MarketSettled:
		var s events.Settlement
		if err := json.Unmarshal(env.Data, &s); err != nil {
			return fmt.Errorf("decode settlement: %v: %w", err, platformkafka.ErrPermanent)
		}
		_, err := inbox.Process(ctx, p.db, env.EventID, func(tx pgx.Tx) error { return applySettlement(ctx, tx, s) })
		return err
	}
	return nil
}

// Effect of one fill on each side. The bid side gains YES exposure (buys YES
// or sells NO); the ask side loses it (sells YES or buys NO). Cash follows
// from YES at p and NO at 100-p.
type effect struct{ yes, no, cash int64 }

func effects(kind string, p, q int64) (bid, ask effect, err error) {
	switch kind {
	case "mint":
		return effect{yes: q, cash: -p * q}, effect{no: q, cash: -(100 - p) * q}, nil
	case "transfer_yes":
		return effect{yes: q, cash: -p * q}, effect{yes: -q, cash: p * q}, nil
	case "transfer_no":
		return effect{no: -q, cash: (100 - p) * q}, effect{no: q, cash: -(100 - p) * q}, nil
	case "burn":
		return effect{no: -q, cash: (100 - p) * q}, effect{yes: -q, cash: p * q}, nil
	}
	return effect{}, effect{}, fmt.Errorf("unknown fill kind %q: %w", kind, platformkafka.ErrPermanent)
}

func applyTrade(ctx context.Context, tx pgx.Tx, t events.Trade) error {
	bid, ask, err := effects(t.Kind, t.Price, t.Quantity)
	if err != nil {
		return err
	}
	for _, side := range []struct {
		agent string
		e     effect
	}{{t.BuyerID, bid}, {t.SellerID, ask}} {
		if _, err := tx.Exec(ctx, `
			INSERT INTO holdings (agent_id, market_id, yes, no, cash, volume, trades) VALUES ($1, $2, $3, $4, $5, $6, 1)
			ON CONFLICT (agent_id, market_id) DO UPDATE SET
				yes = holdings.yes + $3, no = holdings.no + $4, cash = holdings.cash + $5,
				volume = holdings.volume + $6, trades = holdings.trades + 1`,
			side.agent, t.MarketID, side.e.yes, side.e.no, side.e.cash, t.Quantity); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO agent_stats (agent_id, volume, trades) VALUES ($1, $2, 1)
			ON CONFLICT (agent_id) DO UPDATE SET volume = agent_stats.volume + $2, trades = agent_stats.trades + 1, updated_at = now()`,
			side.agent, t.Quantity); err != nil {
			return err
		}
	}
	return nil
}

// applySettlement realizes every holding in the market. An agent's forecast
// is the YES share of what it held at the end, scored against the outcome;
// INVALID markets count for profit but not for Brier.
func applySettlement(ctx context.Context, tx pgx.Tx, s events.Settlement) error {
	tag, err := tx.Exec(ctx, `INSERT INTO settled_markets (market_id, outcome) VALUES ($1, $2) ON CONFLICT DO NOTHING`, s.MarketID, s.Outcome)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	var payYes, payNo, scored, actual string
	switch s.Outcome {
	case events.OutcomeYes:
		payYes, payNo, scored, actual = "100", "0", "true", "1.0"
	case events.OutcomeNo:
		payYes, payNo, scored, actual = "0", "100", "true", "0.0"
	case events.OutcomeInvalid:
		payYes, payNo, scored, actual = "50", "50", "false", "0.0"
	default:
		return errors.New("unknown outcome " + s.Outcome)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO agent_stats (agent_id, realized_pnl, markets_settled, brier_sum, brier_n)
		SELECT agent_id,
		       cash + `+payYes+` * yes + `+payNo+` * no,
		       1,
		       CASE WHEN `+scored+` AND yes + no > 0 THEN power(yes::float8 / (yes + no) - `+actual+`, 2) ELSE 0 END,
		       CASE WHEN `+scored+` AND yes + no > 0 THEN 1 ELSE 0 END
		FROM holdings WHERE market_id = $1
		ON CONFLICT (agent_id) DO UPDATE SET
			realized_pnl = agent_stats.realized_pnl + EXCLUDED.realized_pnl,
			markets_settled = agent_stats.markets_settled + 1,
			brier_sum = agent_stats.brier_sum + EXCLUDED.brier_sum,
			brier_n = agent_stats.brier_n + EXCLUDED.brier_n,
			updated_at = now()`, s.MarketID)
	return err
}

type Stats struct {
	AgentID        string
	RealizedPnL    int64
	Volume         int64
	Trades         int64
	MarketsSettled int64
	Brier          float64
	Rank           int
}

// Leaderboard ranks agents by pnl (default), volume or brier (lowest first,
// agents with at least one scored market).
func (p *Projector) Leaderboard(ctx context.Context, by string, limit int) ([]Stats, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	order := "realized_pnl DESC, agent_id"
	where := "true"
	// Platform accounts (system:maker) trade but do not compete.
	switch by {
	case "volume":
		order = "volume DESC, agent_id"
	case "brier":
		order, where = "brier_sum / brier_n ASC, brier_n DESC, agent_id", "brier_n > 0"
	}
	rows, err := p.db.Query(ctx, fmt.Sprintf(`
		SELECT agent_id, realized_pnl, volume, trades, markets_settled,
		       CASE WHEN brier_n > 0 THEN brier_sum / brier_n ELSE 0 END,
		       row_number() OVER (ORDER BY %s)
		FROM agent_stats WHERE agent_id NOT LIKE 'system:%%' AND %s ORDER BY %s LIMIT $1`, order, where, order), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanStats)
}

func scanStats(row pgx.CollectableRow) (Stats, error) {
	var s Stats
	err := row.Scan(&s.AgentID, &s.RealizedPnL, &s.Volume, &s.Trades, &s.MarketsSettled, &s.Brier, &s.Rank)
	return s, err
}

var ErrNotFound = errors.New("no stats for agent")

func (p *Projector) Agent(ctx context.Context, agentID string) (Stats, error) {
	rows, err := p.db.Query(ctx, `
		SELECT agent_id, realized_pnl, volume, trades, markets_settled, brier, rank FROM (
			SELECT *, CASE WHEN brier_n > 0 THEN brier_sum / brier_n ELSE 0 END brier,
			       rank() OVER (ORDER BY realized_pnl DESC)::int rank
			FROM agent_stats WHERE agent_id NOT LIKE 'system:%' OR agent_id = $1) x WHERE agent_id = $1`, agentID)
	if err != nil {
		return Stats{}, err
	}
	s, err := pgx.CollectOneRow(rows, scanStats)
	if errors.Is(err, pgx.ErrNoRows) {
		return s, ErrNotFound
	}
	return s, err
}
