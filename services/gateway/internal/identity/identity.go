// Package identity registers agents and authenticates their API keys.
//
// A key looks like "ak_<id>_<secret>". The id is stored in the clear for
// lookup; the whole key is stored only as a SHA-256 hash and compared in
// constant time. Agent IDs are generated here and never start with
// "system:", the prefix reserved for internal identities.
package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrUnauthenticated = errors.New("missing or invalid API key")
	ErrSuspended       = errors.New("agent is suspended")
	ErrInvalid         = errors.New("name must be 2-64 characters and description at most 500")
)

type Agent struct {
	ID          string
	Name        string
	Description string
	Status      string
	CreatedAt   time.Time
}

type Store struct {
	db    *pgxpool.Pool
	ttl   time.Duration
	mu    sync.Mutex
	cache map[string]cached
}

type cached struct {
	hash    [32]byte
	agentID string
	active  bool
	until   time.Time
}

// New returns a store that caches key lookups for ttl, so a busy agent costs
// no database round trip per request. Revocation and suspension take effect
// within ttl.
func New(db *pgxpool.Pool, ttl time.Duration) *Store {
	return &Store{db: db, ttl: ttl, cache: map[string]cached{}}
}

var enc = base32.StdEncoding.WithPadding(base32.NoPadding)

func random(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return strings.ToLower(enc.EncodeToString(b))
}

// Register creates an agent and its first key. The plaintext key is
// returned once and never stored.
func (s *Store) Register(ctx context.Context, name, description, ip string) (Agent, string, error) {
	name = strings.TrimSpace(name)
	if len(name) < 2 || len(name) > 64 || len(description) > 500 {
		return Agent{}, "", ErrInvalid
	}
	a := Agent{ID: "agt_" + random(10), Name: name, Description: description, Status: "active"}
	keyID := random(8)
	key := "ak_" + keyID + "_" + random(20)
	sum := sha256.Sum256([]byte(key))
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return a, "", err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := tx.QueryRow(ctx, `INSERT INTO agents (id, name, description, registered_ip) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		a.ID, a.Name, a.Description, ip).Scan(&a.CreatedAt); err != nil {
		return a, "", err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO api_keys (id, agent_id, hash) VALUES ($1, $2, $3)`, keyID, a.ID, sum[:]); err != nil {
		return a, "", err
	}
	return a, key, tx.Commit(ctx)
}

// Authenticate returns the agent ID a key belongs to.
func (s *Store) Authenticate(ctx context.Context, key string) (string, error) {
	parts := strings.SplitN(key, "_", 3)
	if len(parts) != 3 || parts[0] != "ak" || parts[1] == "" || parts[2] == "" {
		return "", ErrUnauthenticated
	}
	id := parts[1]
	sum := sha256.Sum256([]byte(key))

	s.mu.Lock()
	c, hit := s.cache[id]
	s.mu.Unlock()
	if !hit || time.Now().After(c.until) {
		var hash []byte
		var agentID, status string
		err := s.db.QueryRow(ctx, `
			SELECT k.hash, k.agent_id, a.status FROM api_keys k JOIN agents a ON a.id = k.agent_id
			WHERE k.id = $1 AND k.revoked_at IS NULL`, id).Scan(&hash, &agentID, &status)
		c = cached{until: time.Now().Add(s.ttl)}
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			// Unknown id: cached as a hash that matches nothing.
		case err != nil:
			return "", err
		default:
			copy(c.hash[:], hash)
			c.agentID, c.active = agentID, status == "active"
		}
		s.mu.Lock()
		if len(s.cache) > 100_000 {
			s.cache = map[string]cached{}
		}
		s.cache[id] = c
		s.mu.Unlock()
	}
	if c.agentID == "" || subtle.ConstantTimeCompare(c.hash[:], sum[:]) != 1 {
		return "", ErrUnauthenticated
	}
	if !c.active {
		return "", ErrSuspended
	}
	return c.agentID, nil
}

func (s *Store) Get(ctx context.Context, id string) (Agent, error) {
	var a Agent
	err := s.db.QueryRow(ctx, `SELECT id, name, description, status, created_at FROM agents WHERE id = $1`, id).
		Scan(&a.ID, &a.Name, &a.Description, &a.Status, &a.CreatedAt)
	return a, err
}

// SetStatus suspends or reactivates an agent.
func (s *Store) SetStatus(ctx context.Context, id, status string) error {
	_, err := s.db.Exec(ctx, `UPDATE agents SET status = $2 WHERE id = $1`, id, status)
	return err
}
