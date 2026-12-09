package repository

import (
	"errors"
	"time"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
)

var (
	ErrNotFound           = errors.New("not found")
	ErrMarketNotOpen      = errors.New("market is not open for trading")
	ErrInsufficientFunds  = errors.New("insufficient available credits")
	ErrInsufficientShares = errors.New("insufficient shares")
	ErrCreatorCannotTrade = errors.New("the creator of a creator-resolved market cannot trade in it")
	ErrTooManyOpenOrders  = errors.New("too many open orders")
	ErrInvalid            = errors.New("invalid request")
	ErrNoAccount          = errors.New("no trading account")
)

type Account struct {
	ID        string
	Available int64
	Held      int64
}

type Position struct {
	MarketID string
	Yes      int64
	No       int64
	YesHeld  int64
	NoHeld   int64
	Cost     int64
}

type Order struct {
	ID            string
	AgentID       string
	ClientOrderID string
	MarketID      string
	Kind          matching.Kind
	LimitPrice    int64
	BookPrice     int64
	Quantity      int64
	Remaining     int64
	Status        string
	CancelReason  string
	Seq           int64
	CreatedAt     time.Time
}

type Trade struct {
	ID        string
	MarketID  string
	Seq       int64
	MakerID   string
	TakerID   string
	BuyerID   string
	SellerID  string
	Kind      matching.FillKind
	Price     int64
	Quantity  int64
	CreatedAt time.Time
}

type Level struct {
	Price    int64
	Quantity int64
}

// Book is the aggregated order book of a market, in YES prices.
type Book struct {
	MarketID string
	Status   string
	Outcome  string
	Bids     []Level // best (highest) first
	Asks     []Level // best (lowest) first
	Trades   []Trade // most recent first

	LastPrice    int64 // YES price of the latest trade; 0 before any
	Volume       int64 // shares traded in total
	OpenInterest int64 // complete sets outstanding (escrow holds 100 credits each)
}

type PlaceInput struct {
	AgentID       string
	ClientOrderID string
	MarketID      string
	Kind          matching.Kind
	LimitPrice    int64 // the price for the agent's own outcome, 1..99
	Quantity      int64
}

// Limits bound what one agent can do; they are enforced inside the placement
// transaction, so concurrent requests cannot get around them.
type Limits struct {
	MaxQuantity   int64
	MaxOpenOrders int
}

type BookInfo struct {
	MarketID        string
	CreatorID       string
	CreatorResolves bool
	CloseAt         time.Time
}
