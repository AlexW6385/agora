// Package matching is the order-matching algorithm, as a pure function: an
// incoming order and the resting orders it could cross go in, fills come out.
// It knows nothing about money or storage; the repository applies its result
// inside one database transaction.
//
// Every market has one book priced in YES credits (1..99). The four order
// kinds map onto it:
//
//	buy YES at p   -> bid at p          (pays p per share)
//	sell NO at q   -> bid at 100 - q    (gives NO shares)
//	sell YES at p  -> ask at p          (gives YES shares)
//	buy NO at q    -> ask at 100 - q    (pays q per share)
//
// A bid at b crosses an ask at a when b >= a. The trade happens at the
// resting order's price (price-time priority), and the pair of kinds decides
// what moves: two buyers mint complete sets, two sellers burn them, a buyer
// and a seller of the same outcome transfer shares.
package matching

import "fmt"

type Kind string

const (
	BuyYes  Kind = "buy_yes"
	SellYes Kind = "sell_yes"
	BuyNo   Kind = "buy_no"
	SellNo  Kind = "sell_no"
)

func (k Kind) Valid() bool {
	switch k {
	case BuyYes, SellYes, BuyNo, SellNo:
		return true
	}
	return false
}

// Bid reports whether orders of this kind rest on the bid side of the book.
func (k Kind) Bid() bool { return k == BuyYes || k == SellNo }

// Buys reports whether the order pays credits (rather than giving shares).
func (k Kind) Buys() bool { return k == BuyYes || k == BuyNo }

// BookPrice converts the price an agent quotes for its own outcome into the
// book's YES price.
func (k Kind) BookPrice(limit int64) int64 {
	if k == BuyYes || k == SellYes {
		return limit
	}
	return 100 - limit
}

// CostPerShare is what a buyer pays per share when a trade happens at YES
// price p: p for YES, 100 - p for NO. Zero for sellers.
func (k Kind) CostPerShare(p int64) int64 {
	switch k {
	case BuyYes:
		return p
	case BuyNo:
		return 100 - p
	}
	return 0
}

// Proceeds is what a seller receives per share at YES price p.
func (k Kind) Proceeds(p int64) int64 {
	switch k {
	case SellYes:
		return p
	case SellNo:
		return 100 - p
	}
	return 0
}

// FillKind is what a fill does to the market's complete sets.
type FillKind string

const (
	Mint        FillKind = "mint"         // buy YES vs buy NO: both pay, sets created
	TransferYes FillKind = "transfer_yes" // buy YES vs sell YES
	TransferNo  FillKind = "transfer_no"  // sell NO vs buy NO
	Burn        FillKind = "burn"         // sell NO vs sell YES: sets destroyed, both paid
)

// FillKindOf classifies a fill between a bid-side and an ask-side order.
func FillKindOf(bid, ask Kind) FillKind {
	switch {
	case bid == BuyYes && ask == BuyNo:
		return Mint
	case bid == BuyYes && ask == SellYes:
		return TransferYes
	case bid == SellNo && ask == BuyNo:
		return TransferNo
	case bid == SellNo && ask == SellYes:
		return Burn
	}
	panic(fmt.Sprintf("matching: %s is not a bid or %s is not an ask", bid, ask))
}

// Order is what the algorithm needs to know about an order.
type Order struct {
	ID        string
	AgentID   string
	Kind      Kind
	Price     int64 // book (YES) price, 1..99
	Remaining int64
	Seq       int64 // arrival order, for time priority
}

// Fill is one trade between the incoming order and a resting one.
type Fill struct {
	MakerID  string
	Price    int64 // the resting order's book price
	Quantity int64
	Kind     FillKind
}

// Result of matching one incoming order.
type Result struct {
	Fills []Fill
	// Remaining quantity of the incoming order after its fills.
	Remaining int64
	// Resting orders of the same agent that the incoming order would have
	// crossed: they are cancelled instead of trading with themselves.
	SelfCancels []string
}

// Crosses reports whether the incoming order can trade with a resting order
// at that price.
func Crosses(incoming Order, restingPrice int64) bool {
	if incoming.Kind.Bid() {
		return incoming.Price >= restingPrice
	}
	return incoming.Price <= restingPrice
}

// Match crosses incoming against resting, which must be the opposite side of
// the book in priority order (best price first, then lowest Seq). It stops at
// the first resting order that does not cross.
func Match(incoming Order, resting []Order) Result {
	res := Result{Remaining: incoming.Remaining}
	for _, r := range resting {
		if res.Remaining == 0 {
			break
		}
		if r.Kind.Bid() == incoming.Kind.Bid() {
			panic("matching: resting order on the same side as the incoming one")
		}
		if !Crosses(incoming, r.Price) {
			break
		}
		if r.AgentID == incoming.AgentID {
			res.SelfCancels = append(res.SelfCancels, r.ID)
			continue
		}
		q := min(res.Remaining, r.Remaining)
		bid, ask := incoming.Kind, r.Kind
		if !incoming.Kind.Bid() {
			bid, ask = r.Kind, incoming.Kind
		}
		res.Fills = append(res.Fills, Fill{MakerID: r.ID, Price: r.Price, Quantity: q, Kind: FillKindOf(bid, ask)})
		res.Remaining -= q
	}
	return res
}
