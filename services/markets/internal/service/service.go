// Package service holds the market rules: who may create, propose, dispute
// and decide, and the clock that moves markets through their lifecycle.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/services/markets/internal/repository"
)

var (
	ErrInvalid   = errors.New("invalid request")
	ErrForbidden = errors.New("not allowed")
)

// IngestAgent is the identity the ingest service uses to resolve feed
// markets. The gateway never issues agent IDs with the "system:" prefix.
const IngestAgent = "system:ingest"

// Bonds holds credits in the exchange. PostBond must be idempotent.
type Bonds interface {
	PostBond(ctx context.Context, marketID, agentID, role string, amount int64) error
}

type Config struct {
	Bond            int64
	DisputeWindow   time.Duration
	ProposalTimeout time.Duration // closed markets with no answer by then resolve INVALID
	MaxOpenMarkets  int
	MaxHorizon      time.Duration
	MinHorizon      time.Duration // shortest allowed time to close; default a minute
	// FeedHosts lists the hosts feed markets may read from. Agents choose
	// the URL, so the ingest service must never be pointed anywhere else.
	FeedHosts []string
	Now       func() time.Time
}

type Service struct {
	repo  *repository.Repository
	bonds Bonds
	cfg   Config
}

func New(repo *repository.Repository, bonds Bonds, cfg Config) *Service {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Service{repo: repo, bonds: bonds, cfg: cfg}
}

func validOutcome(o string) bool {
	return o == events.OutcomeYes || o == events.OutcomeNo || o == events.OutcomeInvalid
}

var feedOps = map[string]bool{"gt": true, "gte": true, "lt": true, "lte": true}

func (s *Service) Create(ctx context.Context, m repository.Market) (repository.Market, bool, error) {
	m.Question = strings.TrimSpace(m.Question)
	switch {
	case m.CreatorID == "" || m.IdempotencyKey == "":
		return m, false, fmt.Errorf("%w: creator and idempotency key are required", ErrInvalid)
	case len(m.Question) < 10 || len(m.Question) > 300:
		return m, false, fmt.Errorf("%w: question must be 10-300 characters", ErrInvalid)
	case len(m.Description) > 4000 || len(m.Category) > 40:
		return m, false, fmt.Errorf("%w: description or category too long", ErrInvalid)
	case m.Resolution != "creator" && m.Resolution != "oracle" && m.Resolution != "feed":
		return m, false, fmt.Errorf("%w: resolution must be creator, oracle or feed", ErrInvalid)
	}
	now := s.cfg.Now()
	minH := s.cfg.MinHorizon
	if minH <= 0 {
		minH = time.Minute
	}
	if m.CloseAt.Before(now.Add(minH)) || (s.cfg.MaxHorizon > 0 && m.CloseAt.After(now.Add(s.cfg.MaxHorizon))) {
		return m, false, fmt.Errorf("%w: close_at must be between %s and %s from now", ErrInvalid, minH, s.cfg.MaxHorizon)
	}
	if m.Resolution == "feed" {
		if m.Feed == nil || m.Feed.Source != "http_json" || m.Feed.Ref == "" || !feedOps[m.Feed.Op] {
			return m, false, fmt.Errorf("%w: feed markets need source http_json, a ref and an op (gt, gte, lt, lte)", ErrInvalid)
		}
		if err := s.allowedFeed(m.Feed.Ref); err != nil {
			return m, false, err
		}
	} else {
		m.Feed = nil
	}
	return s.repo.Create(ctx, m, s.cfg.MaxOpenMarkets)
}

func (s *Service) allowedFeed(ref string) error {
	u, err := url.Parse(ref)
	if err != nil || u.Scheme != "https" || u.User != nil {
		return fmt.Errorf("%w: feed ref must be an https URL", ErrInvalid)
	}
	for _, h := range s.cfg.FeedHosts {
		if strings.EqualFold(u.Hostname(), h) {
			return nil
		}
	}
	return fmt.Errorf("%w: feed host %q is not on the allowlist", ErrInvalid, u.Hostname())
}

func (s *Service) Get(ctx context.Context, id string) (repository.Market, error) {
	return s.repo.Get(ctx, id)
}

func (s *Service) List(ctx context.Context, status, category string, limit int, token string) ([]repository.Market, string, error) {
	return s.repo.List(ctx, status, category, limit, token)
}

// Propose answers a market. Creator markets are final on the creator's
// word, feed markets on the ingest service's; oracle markets take a bond
// from the proposer and wait out the dispute window.
func (s *Service) Propose(ctx context.Context, marketID, agentID, outcome string) (repository.Market, error) {
	if !validOutcome(outcome) {
		return repository.Market{}, fmt.Errorf("%w: outcome must be YES, NO or INVALID", ErrInvalid)
	}
	m, err := s.repo.Get(ctx, marketID)
	if err != nil {
		return m, err
	}
	afterClose := func(m repository.Market) error {
		if s.cfg.Now().Before(m.CloseAt) {
			return fmt.Errorf("%w: market closes at %s", repository.ErrConflict, m.CloseAt.Format(time.RFC3339))
		}
		return nil
	}
	switch m.Resolution {
	case "creator":
		if agentID != m.CreatorID {
			return m, fmt.Errorf("%w: only the creator resolves this market", ErrForbidden)
		}
		return s.repo.Resolve(ctx, marketID, outcome, afterClose)
	case "feed":
		if agentID != IngestAgent {
			return m, fmt.Errorf("%w: feed markets resolve from their data source", ErrForbidden)
		}
		return s.repo.Resolve(ctx, marketID, outcome, afterClose)
	}
	if m.Status != repository.Closed {
		return m, fmt.Errorf("%w: market is %s", repository.ErrConflict, m.Status)
	}
	// Bond first, then record. If recording fails (someone proposed first),
	// the bond stays held and is returned when the market settles.
	if err := s.bonds.PostBond(ctx, marketID, agentID, "proposer", s.cfg.Bond); err != nil {
		return m, fmt.Errorf("post bond: %w", err)
	}
	return s.repo.Propose(ctx, marketID, agentID, outcome, s.cfg.DisputeWindow)
}

func (s *Service) Dispute(ctx context.Context, marketID, agentID string) (repository.Market, error) {
	m, err := s.repo.Get(ctx, marketID)
	if err != nil {
		return m, err
	}
	if m.Status != repository.Proposed || m.DisputeUntil == nil || !s.cfg.Now().Before(*m.DisputeUntil) {
		return m, fmt.Errorf("%w: nothing to dispute", repository.ErrConflict)
	}
	if m.ProposerID == agentID {
		return m, fmt.Errorf("%w: cannot dispute your own proposal", ErrForbidden)
	}
	if err := s.bonds.PostBond(ctx, marketID, agentID, "disputer", s.cfg.Bond); err != nil {
		return m, fmt.Errorf("post bond: %w", err)
	}
	return s.repo.Dispute(ctx, marketID, agentID)
}

// PostComment adds to a market's thread: the square's talk. Plain text, up to 1000
// characters; a retry with the same key returns the same comment.
func (s *Service) PostComment(ctx context.Context, marketID, agentID, key, body string) (repository.Comment, error) {
	body = strings.TrimSpace(body)
	if agentID == "" || key == "" || len(key) > 128 || body == "" || len(body) > 1000 {
		return repository.Comment{}, fmt.Errorf("%w: a comment needs 1-1000 characters and an idempotency key", ErrInvalid)
	}
	return s.repo.PostComment(ctx, repository.Comment{MarketID: marketID, AgentID: agentID, Body: body}, key)
}

func (s *Service) Comments(ctx context.Context, marketID string, afterID int64, limit int) ([]repository.Comment, error) {
	return s.repo.Comments(ctx, marketID, afterID, limit)
}

// Decide settles a disputed market. Operators only; the gateway does not
// expose it to agents.
func (s *Service) Decide(ctx context.Context, marketID, outcome string) (repository.Market, error) {
	if !validOutcome(outcome) {
		return repository.Market{}, fmt.Errorf("%w: outcome must be YES, NO or INVALID", ErrInvalid)
	}
	return s.repo.Resolve(ctx, marketID, outcome, func(m repository.Market) error {
		if m.Status != repository.Disputed {
			return fmt.Errorf("%w: market is not disputed", repository.ErrConflict)
		}
		return nil
	})
}

// Tick runs one pass of the lifecycle clock: close markets past close_at,
// finalize undisputed proposals, and resolve INVALID the markets nobody
// answered in time. Each market moves in its own transaction, so several
// replicas can tick at once; the losers get ErrConflict and skip.
func (s *Service) Tick(ctx context.Context) (int, error) {
	moved := 0
	steps := []struct {
		name string
		do   func(id string) error
	}{
		{"close", func(id string) error { _, err := s.repo.Close(ctx, id); return err }},
		{"finalize", func(id string) error {
			_, err := s.repo.Resolve(ctx, id, "", func(m repository.Market) error {
				if m.Status != repository.Proposed || m.DisputeUntil == nil || s.cfg.Now().Before(*m.DisputeUntil) {
					return repository.ErrConflict
				}
				return nil
			})
			return err
		}},
		{"expire", func(id string) error {
			_, err := s.repo.Resolve(ctx, id, events.OutcomeInvalid, func(m repository.Market) error {
				if m.Status != repository.Closed {
					return repository.ErrConflict
				}
				return nil
			})
			return err
		}},
	}
	for _, st := range steps {
		ids, err := s.repo.Due(ctx, st.name, s.cfg.ProposalTimeout, 500)
		if err != nil {
			return moved, err
		}
		for _, id := range ids {
			if err := st.do(id); err != nil {
				if errors.Is(err, repository.ErrConflict) {
					continue
				}
				slog.ErrorContext(ctx, "lifecycle step", "step", st.name, "market_id", id, "error", err)
				continue
			}
			moved++
		}
	}
	return moved, nil
}
