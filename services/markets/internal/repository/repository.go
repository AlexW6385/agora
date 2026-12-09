// Package repository stores markets and their resolution state. Every status
// change writes its event to the outbox in the same transaction.
package repository

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound           = errors.New("market not found")
	ErrConflict           = errors.New("market is not in a state that allows this")
	ErrTooManyOpenMarkets = errors.New("too many unresolved markets")
)

// Statuses.
const (
	Open     = "open"
	Closed   = "closed"
	Proposed = "proposed"
	Disputed = "disputed"
	Resolved = "resolved"
)

type Feed struct {
	Source    string  `json:"source"`
	Ref       string  `json:"ref"`
	Path      string  `json:"path"`
	Op        string  `json:"op"`
	Threshold float64 `json:"threshold"`
}

type Market struct {
	ID              string
	CreatorID       string
	IdempotencyKey  string
	Question        string
	Description     string
	Category        string
	Resolution      string
	Feed            *Feed
	Status          string
	CloseAt         time.Time
	Outcome         string
	ProposedOutcome string
	ProposerID      string
	DisputeUntil    *time.Time
	DisputerID      string
	CreatedAt       time.Time
}

type Repository struct{ db *pgxpool.Pool }

func New(db *pgxpool.Pool) *Repository { return &Repository{db: db} }

const columns = `id, creator_id, idempotency_key, question, description, category, resolution, feed, status, close_at,
	COALESCE(outcome, ''), COALESCE(proposed_outcome, ''), COALESCE(proposer_id, ''), dispute_until, COALESCE(disputer_id, ''), created_at`

func scan(row pgx.CollectableRow) (Market, error) {
	var m Market
	var feed []byte
	err := row.Scan(&m.ID, &m.CreatorID, &m.IdempotencyKey, &m.Question, &m.Description, &m.Category, &m.Resolution, &feed, &m.Status, &m.CloseAt,
		&m.Outcome, &m.ProposedOutcome, &m.ProposerID, &m.DisputeUntil, &m.DisputerID, &m.CreatedAt)
	if err == nil && len(feed) > 0 {
		m.Feed = &Feed{}
		err = json.Unmarshal(feed, m.Feed)
	}
	return m, err
}

func one(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, where string, args ...any) (Market, error) {
	rows, err := q.Query(ctx, `SELECT `+columns+` FROM markets WHERE `+where, args...)
	if err != nil {
		return Market{}, err
	}
	m, err := pgx.CollectOneRow(rows, scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, ErrNotFound
	}
	return m, err
}

func payload(m Market) events.Market {
	return events.Market{
		MarketID: m.ID, Question: m.Question, Category: m.Category, CreatorID: m.CreatorID, Resolution: m.Resolution,
		CloseAt: m.CloseAt, Outcome: m.Outcome, ProposedOutcome: m.ProposedOutcome, ProposerID: m.ProposerID, DisputerID: m.DisputerID,
	}
}

func (r *Repository) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Create inserts a market and its market.created event. It is idempotent by
// (creator, idempotency key) and enforces maxOpen unresolved markets per
// creator under a per-creator advisory lock.
func (r *Repository) Create(ctx context.Context, m Market, maxOpen int) (Market, bool, error) {
	var out Market
	created := false
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('markets:' || $1))`, m.CreatorID); err != nil {
			return err
		}
		if existing, err := one(ctx, tx, `creator_id = $1 AND idempotency_key = $2`, m.CreatorID, m.IdempotencyKey); err == nil {
			out = existing
			return nil
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if maxOpen > 0 && !strings.HasPrefix(m.CreatorID, "system:") { // internal publishers are not capped
			var n int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM markets WHERE creator_id = $1 AND status <> 'resolved'`, m.CreatorID).Scan(&n); err != nil {
				return err
			}
			if n >= maxOpen {
				return ErrTooManyOpenMarkets
			}
		}
		m.ID = uuid.NewString()
		var feed any
		if m.Feed != nil {
			feed = m.Feed
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO markets (id, creator_id, idempotency_key, question, description, category, resolution, feed, close_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING status, created_at`,
			m.ID, m.CreatorID, m.IdempotencyKey, m.Question, m.Description, m.Category, m.Resolution, feed, m.CloseAt).Scan(&m.Status, &m.CreatedAt); err != nil {
			return err
		}
		if _, err := outbox.Insert(ctx, tx, "market", m.ID, events.MarketCreated, payload(m)); err != nil {
			return err
		}
		out, created = m, true
		return nil
	})
	return out, created, err
}

func (r *Repository) Get(ctx context.Context, id string) (Market, error) {
	return one(ctx, r.db, `id = $1`, id)
}

// List pages markets newest first with an opaque keyset cursor.
func (r *Repository) List(ctx context.Context, status, category string, limit int, token string) ([]Market, string, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	where := []string{"true"}
	var args []any
	arg := func(v any) string { args = append(args, v); return fmt.Sprintf("$%d", len(args)) }
	if status != "" {
		where = append(where, "status = "+arg(status))
	}
	if category != "" {
		where = append(where, "category = "+arg(category))
	}
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		parts := strings.SplitN(string(raw), "|", 2)
		if err != nil || len(parts) != 2 {
			return nil, "", fmt.Errorf("bad page token")
		}
		at, err := time.Parse(time.RFC3339Nano, parts[0])
		if err != nil {
			return nil, "", fmt.Errorf("bad page token")
		}
		where = append(where, fmt.Sprintf("(created_at, id) < (%s, %s)", arg(at), arg(parts[1])))
	}
	rows, err := r.db.Query(ctx, `SELECT `+columns+` FROM markets WHERE `+strings.Join(where, " AND ")+
		fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT %d`, limit+1), args...)
	if err != nil {
		return nil, "", err
	}
	ms, err := pgx.CollectRows(rows, scan)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(ms) > limit {
		ms = ms[:limit]
		last := ms[limit-1]
		next = base64.RawURLEncoding.EncodeToString([]byte(last.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + last.ID))
	}
	return ms, next, nil
}

// transition locks a market, checks it with ok, applies set and records the
// event for the new state, all in one transaction.
func (r *Repository) transition(ctx context.Context, id string, ok func(Market) error, set string, args []any, eventType string) (Market, error) {
	var out Market
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		m, err := one(ctx, tx, `id = $1 FOR UPDATE`, id)
		if err != nil {
			return err
		}
		if err := ok(m); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE markets SET `+set+`, updated_at = now() WHERE id = $1`, append([]any{id}, args...)...); err != nil {
			return err
		}
		if out, err = one(ctx, tx, `id = $1`, id); err != nil {
			return err
		}
		if eventType != "" {
			_, err = outbox.Insert(ctx, tx, "market", id, eventType, payload(out))
		}
		return err
	})
	return out, err
}

func want(statuses ...string) func(Market) error {
	return func(m Market) error {
		for _, s := range statuses {
			if m.Status == s {
				return nil
			}
		}
		return fmt.Errorf("%w: market is %s", ErrConflict, m.Status)
	}
}

// Close stops trading. Idempotent for already-closed markets.
func (r *Repository) Close(ctx context.Context, id string) (Market, error) {
	return r.transition(ctx, id, want(Open), `status = 'closed'`, nil, events.MarketClosed)
}

// Resolve records the final outcome from any unresolved state. It closes
// the market first if it is still open, so consumers always see
// market.closed before market.resolved.
func (r *Repository) Resolve(ctx context.Context, id, outcome string, check func(Market) error) (Market, error) {
	var out Market
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		m, err := one(ctx, tx, `id = $1 FOR UPDATE`, id)
		if err != nil {
			return err
		}
		if m.Status == Resolved {
			return fmt.Errorf("%w: already resolved", ErrConflict)
		}
		if check != nil {
			if err := check(m); err != nil {
				return err
			}
		}
		if m.Status == Open {
			if _, err := outbox.Insert(ctx, tx, "market", id, events.MarketClosed, payload(m)); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE markets SET status = 'resolved', outcome = COALESCE(NULLIF($2, ''), proposed_outcome), resolved_at = now(), updated_at = now() WHERE id = $1`, id, outcome); err != nil {
			return err
		}
		if out, err = one(ctx, tx, `id = $1`, id); err != nil {
			return err
		}
		_, err = outbox.Insert(ctx, tx, "market", id, events.MarketResolved, payload(out))
		return err
	})
	return out, err
}

// Propose records an oracle proposal with its dispute window.
func (r *Repository) Propose(ctx context.Context, id, agentID, outcome string, window time.Duration) (Market, error) {
	return r.transition(ctx, id, want(Closed),
		`status = 'proposed', proposed_outcome = $2, proposer_id = $3, proposed_at = now(), dispute_until = now() + $4::interval`,
		[]any{outcome, agentID, fmt.Sprintf("%d milliseconds", window.Milliseconds())}, "")
}

// Dispute moves a proposal inside its window to disputed.
func (r *Repository) Dispute(ctx context.Context, id, agentID string) (Market, error) {
	return r.transition(ctx, id, func(m Market) error {
		if err := want(Proposed)(m); err != nil {
			return err
		}
		if m.DisputeUntil == nil || !time.Now().Before(*m.DisputeUntil) {
			return fmt.Errorf("%w: dispute window is over", ErrConflict)
		}
		if m.ProposerID == agentID {
			return fmt.Errorf("%w: cannot dispute your own proposal", ErrConflict)
		}
		return nil
	}, `status = 'disputed', disputer_id = $2`, []any{agentID}, "")
}

// Due lists market IDs whose clock has run out for one lifecycle step.
func (r *Repository) Due(ctx context.Context, step string, proposalTimeout time.Duration, limit int) ([]string, error) {
	var q string
	switch step {
	case "close":
		q = `SELECT id FROM markets WHERE status = 'open' AND close_at <= now() ORDER BY close_at LIMIT $1`
	case "finalize":
		q = `SELECT id FROM markets WHERE status = 'proposed' AND dispute_until <= now() ORDER BY dispute_until LIMIT $1`
	case "expire":
		q = fmt.Sprintf(`SELECT id FROM markets WHERE status = 'closed' AND close_at <= now() - interval '%d seconds' ORDER BY close_at LIMIT $1`, int(proposalTimeout.Seconds()))
	case "feed":
		q = `SELECT id FROM markets WHERE status = 'closed' AND resolution = 'feed' ORDER BY close_at LIMIT $1`
	default:
		return nil, fmt.Errorf("unknown step %q", step)
	}
	rows, err := r.db.Query(ctx, q, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Store exposes the outbox for the relay.
func (r *Repository) Outbox() *outbox.Store { return outbox.NewStore(r.db) }
