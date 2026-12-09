package matching

import (
	"math/rand"
	"sort"
	"testing"
)

func TestFillKinds(t *testing.T) {
	cases := []struct {
		bid, ask Kind
		want     FillKind
	}{
		{BuyYes, BuyNo, Mint},
		{BuyYes, SellYes, TransferYes},
		{SellNo, BuyNo, TransferNo},
		{SellNo, SellYes, Burn},
	}
	for _, c := range cases {
		if got := FillKindOf(c.bid, c.ask); got != c.want {
			t.Errorf("%s vs %s = %s, want %s", c.bid, c.ask, got, c.want)
		}
	}
}

func TestBookPriceAndCosts(t *testing.T) {
	if BuyNo.BookPrice(30) != 70 || SellNo.BookPrice(30) != 70 || BuyYes.BookPrice(30) != 30 {
		t.Fatal("book price conversion")
	}
	// A NO buyer quoting 30 rests as an ask at 70; filled at 70 it pays 30.
	if BuyNo.CostPerShare(70) != 30 || BuyYes.CostPerShare(70) != 70 {
		t.Fatal("cost per share")
	}
	if SellNo.Proceeds(70) != 30 || SellYes.Proceeds(70) != 70 {
		t.Fatal("proceeds")
	}
}

func TestPriceTimePriorityAndMakerPrice(t *testing.T) {
	asks := []Order{
		{ID: "a1", AgentID: "x", Kind: SellYes, Price: 55, Remaining: 5, Seq: 1},
		{ID: "a2", AgentID: "y", Kind: BuyNo, Price: 55, Remaining: 5, Seq: 2},
		{ID: "a3", AgentID: "z", Kind: SellYes, Price: 60, Remaining: 5, Seq: 3},
	}
	in := Order{ID: "b", AgentID: "me", Kind: BuyYes, Price: 60, Remaining: 12}
	res := Match(in, asks)
	if len(res.Fills) != 3 || res.Remaining != 0 {
		t.Fatalf("fills %+v remaining %d", res.Fills, res.Remaining)
	}
	want := []Fill{{"a1", 55, 5, TransferYes}, {"a2", 55, 5, Mint}, {"a3", 60, 2, TransferYes}}
	for i, f := range want {
		if res.Fills[i] != f {
			t.Errorf("fill %d = %+v, want %+v", i, res.Fills[i], f)
		}
	}
}

func TestStopsAtFirstNonCrossing(t *testing.T) {
	bids := []Order{
		{ID: "b1", AgentID: "x", Kind: BuyYes, Price: 40, Remaining: 3, Seq: 1},
		{ID: "b2", AgentID: "y", Kind: SellNo, Price: 30, Remaining: 3, Seq: 2},
	}
	in := Order{ID: "s", AgentID: "me", Kind: SellYes, Price: 35, Remaining: 10}
	res := Match(in, bids)
	if len(res.Fills) != 1 || res.Fills[0].Quantity != 3 || res.Remaining != 7 {
		t.Fatalf("%+v", res)
	}
}

func TestSelfTradeCancelsRestingOrder(t *testing.T) {
	asks := []Order{
		{ID: "mine", AgentID: "me", Kind: SellYes, Price: 50, Remaining: 4, Seq: 1},
		{ID: "theirs", AgentID: "x", Kind: SellYes, Price: 50, Remaining: 4, Seq: 2},
	}
	res := Match(Order{ID: "b", AgentID: "me", Kind: BuyYes, Price: 50, Remaining: 4}, asks)
	if len(res.SelfCancels) != 1 || res.SelfCancels[0] != "mine" || len(res.Fills) != 1 || res.Fills[0].MakerID != "theirs" {
		t.Fatalf("%+v", res)
	}
}

// Property: for random books, fills never exceed either side, never cross the
// incoming limit, respect priority, and quantities add up.
func TestMatchProperties(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	kinds := []Kind{BuyYes, SellYes, BuyNo, SellNo}
	for trial := 0; trial < 2000; trial++ {
		in := Order{ID: "in", AgentID: "me", Kind: kinds[rng.Intn(4)], Price: 1 + rng.Int63n(99), Remaining: 1 + rng.Int63n(50)}
		var resting []Order
		for i := 0; i < rng.Intn(20); i++ {
			k := kinds[rng.Intn(4)]
			if k.Bid() == in.Kind.Bid() {
				continue
			}
			agent := "a"
			if rng.Intn(10) == 0 {
				agent = "me"
			}
			resting = append(resting, Order{ID: string(rune('A' + i)), AgentID: agent, Kind: k, Price: 1 + rng.Int63n(99), Remaining: 1 + rng.Int63n(20), Seq: int64(i)})
		}
		sort.SliceStable(resting, func(i, j int) bool {
			if resting[i].Price != resting[j].Price {
				if in.Kind.Bid() { // resting asks: lowest first
					return resting[i].Price < resting[j].Price
				}
				return resting[i].Price > resting[j].Price
			}
			return resting[i].Seq < resting[j].Seq
		})
		res := Match(in, resting)
		byID := map[string]Order{}
		for _, r := range resting {
			byID[r.ID] = r
		}
		var filled int64
		for _, f := range res.Fills {
			r := byID[f.MakerID]
			if f.Quantity <= 0 || f.Quantity > r.Remaining {
				t.Fatalf("bad quantity %+v vs %+v", f, r)
			}
			if f.Price != r.Price || !Crosses(in, f.Price) {
				t.Fatalf("bad price %+v for %+v", f, in)
			}
			if r.AgentID == in.AgentID {
				t.Fatal("self trade")
			}
			filled += f.Quantity
		}
		if filled+res.Remaining != in.Remaining || res.Remaining < 0 {
			t.Fatalf("quantities %d + %d != %d", filled, res.Remaining, in.Remaining)
		}
	}
}
