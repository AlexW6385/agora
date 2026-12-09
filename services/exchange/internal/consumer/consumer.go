// Package consumer applies market lifecycle events to the exchange: a market
// that is created gets a book, a closed market stops trading, and a resolved
// market is settled. Every handler is idempotent, so redelivery is harmless.
package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/AlexW6385/agora/internal/contracts/events"
	platformkafka "github.com/AlexW6385/agora/internal/platform/kafka"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/segmentio/kafka-go"
)

type Handler struct {
	repo  *repository.Repository
	batch int
}

func New(repo *repository.Repository, settleBatch int) *Handler {
	return &Handler{repo: repo, batch: settleBatch}
}

func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	env, err := events.Decode(msg.Value)
	if err != nil {
		return fmt.Errorf("decode envelope: %v: %w", err, platformkafka.ErrPermanent)
	}
	var m events.Market
	if err := json.Unmarshal(env.Data, &m); err != nil {
		return fmt.Errorf("decode market: %v: %w", err, platformkafka.ErrPermanent)
	}
	return h.Apply(ctx, env.EventType, m)
}

// Apply is Handle without Kafka, for tests and replays.
func (h *Handler) Apply(ctx context.Context, eventType string, m events.Market) error {
	switch eventType {
	case events.MarketCreated:
		return h.repo.OpenBook(ctx, repository.BookInfo{
			MarketID: m.MarketID, CreatorID: m.CreatorID, CreatorResolves: m.Resolution == "creator", CloseAt: m.CloseAt,
		})
	case events.MarketClosed:
		return h.repo.CloseBook(ctx, m.MarketID)
	case events.MarketResolved:
		s, err := h.repo.Resolve(ctx, m.MarketID, m.Outcome, repository.BondResult{ProposerID: m.ProposerID, Proposed: m.ProposedOutcome, DisputerID: m.DisputerID}, h.batch)
		if err != nil {
			return err
		}
		if s != nil {
			slog.InfoContext(ctx, "market settled", "market_id", m.MarketID, "outcome", s.Outcome, "positions", s.Positions, "paid", s.Paid)
		}
	}
	return nil
}
