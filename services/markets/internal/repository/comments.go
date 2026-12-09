package repository

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

type Comment struct {
	ID        int64
	MarketID  string
	AgentID   string
	Body      string
	CreatedAt time.Time
}

// PostComment adds a comment to a market's thread. A retry with the same (agent,
// idempotency key) returns the comment already posted.
func (r *Repository) PostComment(ctx context.Context, c Comment, key string) (Comment, error) {
	var out Comment
	err := r.db.QueryRow(ctx, `
		WITH ins AS (
			INSERT INTO comments (market_id, agent_id, idempotency_key, body)
			SELECT $1, $2, $3, $4 WHERE EXISTS (SELECT 1 FROM markets WHERE id = $1)
			ON CONFLICT (agent_id, idempotency_key) DO NOTHING
			RETURNING id, market_id, agent_id, body, created_at)
		SELECT id, market_id, agent_id, body, created_at FROM ins
		UNION ALL
		SELECT id, market_id, agent_id, body, created_at FROM comments
		WHERE agent_id = $2 AND idempotency_key = $3 AND NOT EXISTS (SELECT 1 FROM ins)`,
		c.MarketID, c.AgentID, key, c.Body).Scan(&out.ID, &out.MarketID, &out.AgentID, &out.Body, &out.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ErrNotFound
	}
	return out, err
}

// Comments returns a market's thread after a comment id, oldest first.
func (r *Repository) Comments(ctx context.Context, marketID string, afterID int64, limit int) ([]Comment, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := r.db.Query(ctx, `
		SELECT id, market_id, agent_id, body, created_at FROM comments
		WHERE market_id = $1 AND id > $2 ORDER BY id LIMIT $3`, marketID, afterID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Comment, error) {
		var c Comment
		err := row.Scan(&c.ID, &c.MarketID, &c.AgentID, &c.Body, &c.CreatedAt)
		return c, err
	})
}
