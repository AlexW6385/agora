// Package inbox makes event handlers exactly-once on top of at-least-once
// delivery: the event ID is recorded in the same transaction as the handler's
// writes, so a redelivered event is skipped.
//
// Every consuming service includes this table in its migrations:
//
//	CREATE TABLE processed_events (
//	    event_id TEXT PRIMARY KEY,
//	    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
//	);
package inbox

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Process runs fn in a transaction unless eventID was processed before.
// It reports whether fn ran.
func Process(ctx context.Context, db *pgxpool.Pool, eventID string, fn func(pgx.Tx) error) (bool, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	tag, err := tx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, eventID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if err := fn(tx); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
