package repository

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// MakerID is the platform's market-making account. Agent IDs with the
// system: prefix are never issued, so no agent can act as it.
const MakerID = "system:maker"

// PlatformCreator is the creator ID of markets the platform publishes.
const PlatformCreator = "system:ingest"

// MakerBook is an open market the maker quotes in.
type MakerBook struct {
	MarketID string
	NextSeq  int64
	CloseAt  time.Time
}

// MakerBooks lists the open, platform-published markets that are still
// before their close time. NextSeq changes with every order and trade, so the
// maker can skip markets where nothing happened.
func (r *Repository) MakerBooks(ctx context.Context) ([]MakerBook, error) {
	rows, err := r.db.Query(ctx, `
		SELECT market_id, next_seq, close_at FROM books
		WHERE status = 'open' AND creator_id = $1 AND close_at > now()
		ORDER BY market_id`, PlatformCreator)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (MakerBook, error) {
		var b MakerBook
		err := row.Scan(&b.MarketID, &b.NextSeq, &b.CloseAt)
		return b, err
	})
}

// PositionIn returns an agent's YES and NO shares in one market, held ones
// included.
func (r *Repository) PositionIn(ctx context.Context, agentID, marketID string) (yes, no int64, err error) {
	err = r.db.QueryRow(ctx, `SELECT yes + yes_held, no + no_held FROM positions WHERE agent_id = $1 AND market_id = $2`,
		agentID, marketID).Scan(&yes, &no)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, nil
	}
	return yes, no, err
}

// OpenOrdersIn returns an agent's open orders in one market.
func (r *Repository) OpenOrdersIn(ctx context.Context, agentID, marketID string) ([]Order, error) {
	rows, err := r.db.Query(ctx, `SELECT `+orderColumns+` FROM orders WHERE agent_id = $1 AND market_id = $2 AND status = 'open'`,
		agentID, marketID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanOrderRow)
}
