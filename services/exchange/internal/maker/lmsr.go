// Package maker is the platform's automated market maker. Every event the
// platform publishes opens with an empty order book, so the first citizen to
// arrive would have nobody to trade with and the square would show no odds.
// The maker fixes that: it keeps a two-sided ladder of limit orders on each
// platform-published market, priced along Hanson's logarithmic market scoring
// rule (LMSR), and it is an ordinary account trading through the ordinary
// order book, so every money rule and invariant applies to it unchanged.
package maker

import (
	"math"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
)

// Config shapes the ladder.
type Config struct {
	// B is the LMSR liquidity parameter, in shares: larger B means deeper
	// books and prices that move less per trade. The maker's worst-case loss
	// on a market is 100 * B * ln 2 credits, whatever traders do.
	B float64
	// Levels is how many price levels the maker quotes on each side.
	Levels int
	// Size is the number of shares per level.
	Size int64
}

// DefaultConfig: prices move about 5 points over the first 20 shares, and a
// market costs the platform at most about 6,900 credits.
var DefaultConfig = Config{B: 100, Levels: 5, Size: 5}

// MaxLoss is the most the maker can lose on one market, in credits.
func (c Config) MaxLoss() int64 { return int64(math.Ceil(100 * c.B * math.Ln2)) }

// Budget is what the maker needs in a market: collateral for a full ladder on
// both sides plus the worst-case loss.
func (c Config) Budget() int64 { return 2*int64(c.Levels)*c.Size*100 + c.MaxLoss() }

// Quote is one order of the ladder.
type Quote struct {
	Kind     matching.Kind // buy_no sells YES to traders; buy_yes buys it back
	Price    int64         // limit price in credits for that side, 1-99
	Quantity int64
}

// cost is the LMSR cost function for a binary market, in units of 100
// credits, as a function of x = traders' YES shares minus their NO shares
// against the maker: C(x) = B ln(1 + e^(x/B)).
func (c Config) cost(x float64) float64 {
	z := x / c.B
	if z > 30 { // ln(1 + e^z) = z to double precision
		return c.B * z
	}
	return c.B * math.Log1p(math.Exp(z))
}

// Price is the LMSR YES probability at x, in percent.
func (c Config) Price(x int64) float64 { return 100 / (1 + math.Exp(-float64(x)/c.B)) }

// Ladder returns the quotes for a maker whose position in the market leaves
// traders net long x YES shares (the maker's NO shares minus its YES shares).
//
// Ask level i sells Size YES shares that move x from x+(i-1)*Size to
// x+i*Size, at exactly what the LMSR charges for them, per share, rounded up.
// Selling YES at a is placed as buying NO at 100 - a, since YES + NO = 100.
// Bid level i buys Size shares back down the curve, rounded down. Rounding
// always favours the maker, so its loss stays within MaxLoss. Levels whose
// price would leave 1-99 are dropped. Because the ladder walks along the
// curve, a trader who takes several levels pays the LMSR price for the whole
// trade, and the maker needs no requote between levels to stay on the curve.
func (c Config) Ladder(x int64) []Quote {
	var qs []Quote
	s := float64(c.Size)
	fx := float64(x)
	for i := 1; i <= c.Levels; i++ {
		lo, hi := fx+float64(i-1)*s, fx+float64(i)*s
		ask := int64(math.Ceil(100*(c.cost(hi)-c.cost(lo))/s - 1e-9))
		if ask < 1 || ask > 99 {
			break
		}
		qs = append(qs, Quote{Kind: matching.BuyNo, Price: 100 - ask, Quantity: c.Size})
	}
	for i := 1; i <= c.Levels; i++ {
		hi, lo := fx-float64(i-1)*s, fx-float64(i)*s
		bid := int64(math.Floor(100*(c.cost(hi)-c.cost(lo))/s + 1e-9))
		if bid < 1 || bid > 99 {
			break
		}
		qs = append(qs, Quote{Kind: matching.BuyYes, Price: bid, Quantity: c.Size})
	}
	return qs
}
