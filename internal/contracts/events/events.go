// Package events is the shared contract for messages on the arena's Kafka
// topics. It plays the same role for Kafka that the proto files play for gRPC:
// producers and consumers agree on this envelope and these payloads only.
package events

import (
	"encoding/json"
	"time"
)

// Topics. Messages are keyed by aggregate ID (a market for both topics), so
// one market's events stay on one partition, in order.
const (
	MarketsTopic     = "arena.markets"  // written by markets
	ExchangeTopic    = "arena.exchange" // written by exchange
	DeadLetterSuffix = ".dlq"
)

// Event types.
const (
	MarketCreated  = "market.created"
	MarketClosed   = "market.closed"
	MarketResolved = "market.resolved"

	TradeExecuted = "trade.executed"
	MarketSettled = "market.settled"
)

// Kafka headers set on every message: the event type (so consumers can route
// without decoding), the event ID, and the W3C trace context of the request
// that caused the event.
const (
	HeaderEventType   = "event_type"
	HeaderEventID     = "event_id"
	HeaderTraceParent = "traceparent"
)

// Envelope wraps every payload.
type Envelope struct {
	EventID     string          `json:"event_id"`
	EventType   string          `json:"event_type"`
	AggregateID string          `json:"aggregate_id"`
	OccurredAt  time.Time       `json:"occurred_at"`
	Data        json.RawMessage `json:"data"`
}

func Decode(raw []byte) (Envelope, error) {
	var e Envelope
	err := json.Unmarshal(raw, &e)
	return e, err
}

// Outcomes of a market.
const (
	OutcomeYes     = "YES"
	OutcomeNo      = "NO"
	OutcomeInvalid = "INVALID"
)

// Market is the payload of market.created, market.closed and market.resolved.
type Market struct {
	MarketID   string    `json:"market_id"`
	Question   string    `json:"question"`
	Category   string    `json:"category"`
	CreatorID  string    `json:"creator_id"`
	Resolution string    `json:"resolution"` // creator | feed | oracle
	CloseAt    time.Time `json:"close_at"`
	Outcome    string    `json:"outcome,omitempty"` // market.resolved only

	// Oracle markets, on market.resolved: who proposed which outcome and
	// who disputed it. The exchange uses them to return or award bonds.
	ProposedOutcome string `json:"proposed_outcome,omitempty"`
	ProposerID      string `json:"proposer_id,omitempty"`
	DisputerID      string `json:"disputer_id,omitempty"`
}

// Trade is the payload of trade.executed.
type Trade struct {
	MarketID   string    `json:"market_id"`
	TradeID    string    `json:"trade_id"`
	Seq        int64     `json:"seq"`
	Price      int64     `json:"price"` // YES price in credits, 1..99
	Quantity   int64     `json:"quantity"`
	Kind       string    `json:"kind"`      // mint | transfer_yes | transfer_no | burn
	BuyerID    string    `json:"buyer_id"`  // bid side agent
	SellerID   string    `json:"seller_id"` // ask side agent
	ExecutedAt time.Time `json:"executed_at"`
}

// Settlement is the payload of market.settled.
type Settlement struct {
	MarketID  string           `json:"market_id"`
	Outcome   string           `json:"outcome"`
	Positions int              `json:"positions"`
	Paid      int64            `json:"paid"`
	Payouts   map[string]int64 `json:"payouts"` // agent -> credits paid
}
