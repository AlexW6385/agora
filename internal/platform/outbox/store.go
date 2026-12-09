package outbox

import (
	"context"
	"encoding/json"
	"time"

	"github.com/AlexW6385/agora/internal/platform/obs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema is the outbox table every publishing service includes in its first
// migration.
//
//	CREATE TABLE outbox_events (
//	    id TEXT PRIMARY KEY,
//	    seq BIGSERIAL NOT NULL,              -- commit order, kept per aggregate
//	    aggregate_type TEXT NOT NULL,
//	    aggregate_id TEXT NOT NULL,
//	    event_type TEXT NOT NULL,
//	    payload JSONB NOT NULL,
//	    trace_parent TEXT NOT NULL DEFAULT '',
//	    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'failed')),
//	    attempts INTEGER NOT NULL DEFAULT 0,
//	    last_error TEXT NOT NULL DEFAULT '',
//	    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
//	    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
//	    published_at TIMESTAMPTZ
//	);
const Schema = "outbox_events"

// Event is one committed outbox row.
type Event struct {
	ID          string
	AggregateID string
	EventType   string
	Payload     []byte
	TraceParent string
	Attempts    int
	CreatedAt   time.Time
}

// Insert writes an event in tx, so it commits or rolls back with the state
// change it describes. data is wrapped in the shared envelope (events.Envelope
// shape: event_id, event_type, aggregate_id, occurred_at, data).
func Insert(ctx context.Context, tx pgx.Tx, aggregateType, aggregateID, eventType string, data any) (string, error) {
	id := uuid.NewString()
	raw, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	payload, err := json.Marshal(map[string]any{
		"event_id":     id,
		"event_type":   eventType,
		"aggregate_id": aggregateID,
		"occurred_at":  time.Now().UTC(),
		"data":         json.RawMessage(raw),
	})
	if err != nil {
		return "", err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, trace_parent)
		VALUES ($1, $2, $3, $4, $5, $6)`, id, aggregateType, aggregateID, eventType, payload, obs.TraceParent(ctx))
	return id, err
}

// Store claims committed outbox rows for a Publisher.
type Store struct {
	db *pgxpool.Pool
}

func NewStore(db *pgxpool.Pool) *Store { return &Store{db: db} }

// ClaimOutbox locks up to limit pending events, hands them to publish, and
// records the outcome in the same transaction. FOR UPDATE SKIP LOCKED gives
// each event to exactly one of several relays; an event is claimed only when
// no earlier event of the same aggregate is still pending, so one aggregate's
// events are published in commit order even across relays.
func (s *Store) ClaimOutbox(ctx context.Context, limit, maxAttempts int, publish func([]Event) (map[string]bool, error)) (int, error) {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	rows, err := tx.Query(ctx, `
		SELECT id, aggregate_id, event_type, payload, trace_parent, attempts, created_at
		FROM outbox_events e
		WHERE status = 'pending' AND next_attempt_at <= now()
		  AND NOT EXISTS (
		      SELECT 1 FROM outbox_events earlier
		      WHERE earlier.aggregate_id = e.aggregate_id
		        AND earlier.status = 'pending'
		        AND earlier.seq < e.seq)
		ORDER BY seq
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	var batch []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.AggregateID, &e.EventType, &e.Payload, &e.TraceParent, &e.Attempts, &e.CreatedAt); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		return 0, nil
	}

	delivered, publishErr := publish(batch)
	lastError := ""
	if publishErr != nil {
		lastError = publishErr.Error()
	}
	var published []string
	for _, e := range batch {
		if delivered[e.ID] {
			published = append(published, e.ID)
			continue
		}
		backoff := time.Duration(1<<min(e.Attempts, 8)) * time.Second
		if _, err := tx.Exec(ctx, `
			UPDATE outbox_events
			SET attempts = attempts + 1, last_error = $2,
			    next_attempt_at = now() + make_interval(secs => $3),
			    status = CASE WHEN attempts + 1 >= $4 THEN 'failed' ELSE 'pending' END
			WHERE id = $1`, e.ID, lastError, backoff.Seconds(), maxAttempts); err != nil {
			return 0, err
		}
	}
	if len(published) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox_events SET status = 'published', published_at = now() WHERE id = ANY($1)`, published); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(batch), publishErr
}
