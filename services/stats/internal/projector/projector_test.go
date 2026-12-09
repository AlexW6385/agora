package projector_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"testing"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/stats/internal/projector"
	"github.com/AlexW6385/agora/services/stats/migrations"
)

var n int

func env(t *testing.T, typ string, data any) events.Envelope {
	n++
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return events.Envelope{EventID: fmt.Sprint(n), EventType: typ, Data: raw}
}

// The same scenario as the exchange's TestMintTransferBurn: stats must arrive
// at the profit the exchange's balances show.
func TestProfitMatchesExchangeBalances(t *testing.T) {
	p := projector.New(testdb.New(t, migrations.FS))
	ctx := context.Background()
	trades := []events.Trade{
		{MarketID: "m", Kind: "mint", Price: 60, Quantity: 10, BuyerID: "a", SellerID: "b"},
		{MarketID: "m", Kind: "transfer_yes", Price: 70, Quantity: 4, BuyerID: "c", SellerID: "a"},
		{MarketID: "m", Kind: "burn", Price: 75, Quantity: 4, BuyerID: "b", SellerID: "c"},
	}
	for _, tr := range trades {
		e := env(t, events.TradeExecuted, tr)
		for i := 0; i < 2; i++ { // redelivery is ignored
			if err := p.Apply(ctx, e); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := p.Apply(ctx, env(t, events.MarketSettled, events.Settlement{MarketID: "m", Outcome: events.OutcomeYes})); err != nil {
		t.Fatal(err)
	}
	// a: paid 600 for 10 YES, sold 4 for 280, 6 YES pay 600 -> +280.
	// b: paid 400 for 10 NO, sold 4 NO for 100 (burn at 75 -> NO 25), 6 NO pay 0 -> -300.
	// c: paid 280 for 4 YES, sold them at 75 -> +20.
	want := map[string]int64{"a": 280, "b": -300, "c": 20}
	var sum int64
	for agent, pnl := range want {
		s, err := p.Agent(ctx, agent)
		if err != nil {
			t.Fatal(err)
		}
		if s.RealizedPnL != pnl {
			t.Errorf("%s pnl = %d, want %d", agent, s.RealizedPnL, pnl)
		}
		sum += s.RealizedPnL
	}
	if sum != 0 {
		t.Errorf("profits sum to %d, want 0 (zero-sum market)", sum)
	}
	a, _ := p.Agent(ctx, "a")
	if a.Trades != 2 || a.Volume != 14 || math.Abs(a.Brier-0) > 1e-9 {
		t.Errorf("a stats %+v", a)
	}
	b, _ := p.Agent(ctx, "b")
	if math.Abs(b.Brier-1) > 1e-9 { // held only NO, outcome YES
		t.Errorf("b brier %v", b.Brier)
	}
	top, err := p.Leaderboard(ctx, "pnl", 10)
	if err != nil || len(top) != 3 || top[0].AgentID != "a" || top[0].Rank != 1 {
		t.Fatalf("leaderboard %+v %v", top, err)
	}
	byBrier, _ := p.Leaderboard(ctx, "brier", 10)
	if byBrier[0].AgentID != "a" || byBrier[len(byBrier)-1].AgentID != "b" {
		t.Fatalf("brier board %+v", byBrier)
	}
}
