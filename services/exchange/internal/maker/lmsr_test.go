package maker

import (
	"math/rand"
	"testing"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
)

func TestLadderShape(t *testing.T) {
	c := DefaultConfig
	for _, x := range []int64{-600, -200, -5, 0, 7, 150, 600} {
		var asks, bids []int64
		for _, q := range c.Ladder(x) {
			if q.Price < 1 || q.Price > 99 || q.Quantity != c.Size {
				t.Fatalf("x=%d: bad quote %+v", x, q)
			}
			switch q.Kind {
			case matching.BuyNo:
				asks = append(asks, 100-q.Price) // the YES price it sells at
			case matching.BuyYes:
				bids = append(bids, q.Price)
			default:
				t.Fatalf("x=%d: unexpected kind %s", x, q.Kind)
			}
		}
		for i := 1; i < len(asks); i++ {
			if asks[i] < asks[i-1] {
				t.Fatalf("x=%d: asks not rising: %v", x, asks)
			}
		}
		for i := 1; i < len(bids); i++ {
			if bids[i] > bids[i-1] {
				t.Fatalf("x=%d: bids not falling: %v", x, bids)
			}
		}
		if len(asks) > 0 && len(bids) > 0 && bids[0] >= asks[0] {
			t.Fatalf("x=%d: crossed ladder: bid %d ask %d", x, bids[0], asks[0])
		}
		if len(asks) > 0 && len(bids) > 0 {
			if p := c.Price(x); float64(bids[0]) > p || float64(asks[0]) < p {
				t.Fatalf("x=%d: LMSR price %.2f outside the inside quotes %d-%d", x, p, bids[0], asks[0])
			}
		}
	}
	if got := c.Ladder(0); len(got) != 2*c.Levels {
		t.Fatalf("a fresh market should get a full ladder, got %d quotes", len(got))
	}
}

// TestMakerLossIsBounded plays random traders against the ladder: they take
// any number of shares from either side, partially filling levels, while the
// maker requotes only some of the time. Whatever they do and however the
// market resolves, the maker never loses more than 100 * B * ln 2 credits.
func TestMakerLossIsBounded(t *testing.T) {
	c := DefaultConfig
	type level struct{ price, qty int64 } // YES price
	split := func(x int64) (asks, bids []level) {
		for _, q := range c.Ladder(x) {
			if q.Kind == matching.BuyNo {
				asks = append(asks, level{100 - q.Price, q.Quantity})
			} else {
				bids = append(bids, level{q.Price, q.Quantity})
			}
		}
		return
	}
	worst := int64(0)
	for trial := 0; trial < 2000; trial++ {
		r := rand.New(rand.NewSource(int64(trial)))
		var x, cash, yes, no int64
		asks, bids := split(0)
		buyBias := []float64{0.3, 0.5, 0.7}[r.Intn(3)]
		for step := r.Intn(600) + 1; step > 0; step-- {
			buying := r.Float64() < buyBias
			book := &bids
			if buying {
				book = &asks
			}
			for q := int64(r.Intn(12) + 1); q > 0 && len(*book) > 0; {
				l := &(*book)[0]
				n := min(q, l.qty)
				q -= n
				if buying { // trader buys YES: the maker paid 100-p for NO
					cash -= (100 - l.price) * n
					no += n
					x += n
				} else { // trader sells YES: the maker paid p for it
					cash -= l.price * n
					yes += n
					x -= n
				}
				if l.qty -= n; l.qty == 0 {
					*book = (*book)[1:]
				}
			}
			if r.Intn(2) == 0 {
				asks, bids = split(x)
			}
		}
		loss := -min(cash+100*yes, cash+100*no)
		worst = max(worst, loss)
	}
	if worst > c.MaxLoss() {
		t.Fatalf("worst loss %d credits exceeds the bound %d", worst, c.MaxLoss())
	}
	t.Logf("worst loss over 2000 random markets: %d credits (bound %d)", worst, c.MaxLoss())
}
