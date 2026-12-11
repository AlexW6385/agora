package repository_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/AlexW6385/agora/services/exchange/migrations"
)

const stake = 10_000

func setup(t *testing.T, agents ...string) (*repository.Repository, string) {
	t.Helper()
	repo := repository.New(testdb.New(t, migrations.FS))
	ctx := context.Background()
	for _, a := range agents {
		if _, err := repo.OpenAccount(ctx, a, stake); err != nil {
			t.Fatal(err)
		}
	}
	market := "m1"
	if err := repo.OpenBook(ctx, repository.BookInfo{MarketID: market, CreatorID: "creator", CreatorResolves: true, CloseAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	return repo, market
}

var seq int

func place(t *testing.T, repo *repository.Repository, agent, market string, kind matching.Kind, price, qty int64) (repository.Order, []repository.Trade) {
	t.Helper()
	seq++
	o, trades, _, err := repo.PlaceOrder(context.Background(), repository.PlaceInput{
		AgentID: agent, ClientOrderID: fmt.Sprintf("c%d", seq), MarketID: market, Kind: kind, LimitPrice: price, Quantity: qty,
	}, repository.Limits{})
	if err != nil {
		t.Fatalf("place %s %s %d@%d: %v", agent, kind, qty, price, err)
	}
	return o, trades
}

func balance(t *testing.T, repo *repository.Repository, agent string) repository.Account {
	t.Helper()
	a, err := repo.GetAccount(context.Background(), agent)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func assertInvariants(t *testing.T, repo *repository.Repository) {
	t.Helper()
	v, err := repo.CheckInvariants(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range v {
		t.Errorf("invariant broken: %s", x)
	}
}

func TestOpenAccountIsIdempotent(t *testing.T) {
	repo, _ := setup(t, "a")
	if _, err := repo.OpenAccount(context.Background(), "a", stake); err != nil {
		t.Fatal(err)
	}
	if got := balance(t, repo, "a").Available; got != stake {
		t.Fatalf("stake paid twice: %d", got)
	}
	n, err := repo.GrantDaily(context.Background(), "2026-12-08", 100, 1)
	if err != nil || n != 1 {
		t.Fatalf("daily grant: %d %v", n, err)
	}
	n, _ = repo.GrantDaily(context.Background(), "2026-12-08", 100, 1)
	if n != 0 {
		t.Fatalf("daily grant paid twice")
	}
	assertInvariants(t, repo)
}

func TestMintTransferBurn(t *testing.T) {
	repo, m := setup(t, "a", "b", "c")

	// a bids YES at 60; b buys NO at 45 (asks YES at 55): mint at 60.
	place(t, repo, "a", m, matching.BuyYes, 60, 10)
	_, trades := place(t, repo, "b", m, matching.BuyNo, 45, 10)
	if len(trades) != 1 || trades[0].Kind != matching.Mint || trades[0].Price != 60 {
		t.Fatalf("want one mint at 60, got %+v", trades)
	}
	// b pays 40 per NO share (100-60), not its limit 45.
	if a, b := balance(t, repo, "a"), balance(t, repo, "b"); a.Available != stake-600 || b.Available != stake-400 || a.Held != 0 || b.Held != 0 {
		t.Fatalf("after mint a=%+v b=%+v", a, b)
	}
	assertInvariants(t, repo)

	// a sells 4 YES at 70 to c: transfer.
	place(t, repo, "a", m, matching.SellYes, 70, 4)
	_, trades = place(t, repo, "c", m, matching.BuyYes, 75, 4)
	if len(trades) != 1 || trades[0].Kind != matching.TransferYes || trades[0].Price != 70 {
		t.Fatalf("want transfer at 70, got %+v", trades)
	}
	if c := balance(t, repo, "c"); c.Available != stake-280 {
		t.Fatalf("c should pay maker price: %+v", c)
	}
	assertInvariants(t, repo)

	// b sells 4 NO at 25 (bids YES at 75) and c sells 4 YES at 75: burn.
	place(t, repo, "b", m, matching.SellNo, 25, 4)
	_, trades = place(t, repo, "c", m, matching.SellYes, 75, 4)
	if len(trades) != 1 || trades[0].Kind != matching.Burn {
		t.Fatalf("want burn, got %+v", trades)
	}
	if c := balance(t, repo, "c"); c.Available != stake-280+300 {
		t.Fatalf("c after burn: %+v", c)
	}
	assertInvariants(t, repo)
	b, err := repo.GetBook(context.Background(), m, 10)
	if err != nil || b.LastPrice != 75 || b.Volume != 18 || b.OpenInterest != 6 {
		t.Fatalf("odds and volume: last %d volume %d open %d (%v)", b.LastPrice, b.Volume, b.OpenInterest, err)
	}
}

func TestCollateralAndCancel(t *testing.T) {
	repo, m := setup(t, "a")
	o, _ := place(t, repo, "a", m, matching.BuyYes, 40, 100)
	if a := balance(t, repo, "a"); a.Available != stake-4000 || a.Held != 4000 {
		t.Fatalf("hold: %+v", a)
	}
	_, _, _, err := repo.PlaceOrder(context.Background(), repository.PlaceInput{AgentID: "a", ClientOrderID: "big", MarketID: m, Kind: matching.BuyYes, LimitPrice: 99, Quantity: 1000}, repository.Limits{})
	if !errors.Is(err, repository.ErrInsufficientFunds) {
		t.Fatalf("want insufficient funds, got %v", err)
	}
	_, _, _, err = repo.PlaceOrder(context.Background(), repository.PlaceInput{AgentID: "a", ClientOrderID: "s", MarketID: m, Kind: matching.SellYes, LimitPrice: 50, Quantity: 1}, repository.Limits{})
	if !errors.Is(err, repository.ErrInsufficientShares) {
		t.Fatalf("want insufficient shares, got %v", err)
	}
	if _, err := repo.CancelOrder(context.Background(), "a", o.ID); err != nil {
		t.Fatal(err)
	}
	if a := balance(t, repo, "a"); a.Available != stake || a.Held != 0 {
		t.Fatalf("release: %+v", a)
	}
	assertInvariants(t, repo)
}

func TestPlaceIsIdempotent(t *testing.T) {
	repo, m := setup(t, "a")
	in := repository.PlaceInput{AgentID: "a", ClientOrderID: "same", MarketID: m, Kind: matching.BuyYes, LimitPrice: 30, Quantity: 10}
	o1, _, c1, err := repo.PlaceOrder(context.Background(), in, repository.Limits{})
	if err != nil || !c1 {
		t.Fatal(err)
	}
	o2, _, c2, err := repo.PlaceOrder(context.Background(), in, repository.Limits{})
	if err != nil || c2 || o2.ID != o1.ID {
		t.Fatalf("retry created a new order: %v %v %v", err, c2, o2.ID)
	}
	if a := balance(t, repo, "a"); a.Held != 300 {
		t.Fatalf("collateral taken twice: %+v", a)
	}
}

func TestRulesAndLimits(t *testing.T) {
	repo, m := setup(t, "a", "creator")
	ctx := context.Background()
	_, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{AgentID: "creator", ClientOrderID: "x", MarketID: m, Kind: matching.BuyYes, LimitPrice: 50, Quantity: 1}, repository.Limits{})
	if !errors.Is(err, repository.ErrCreatorCannotTrade) {
		t.Fatalf("creator traded own market: %v", err)
	}
	lim := repository.Limits{MaxOpenOrders: 2, MaxQuantity: 100}
	for i := 0; i < 2; i++ {
		if _, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{AgentID: "a", ClientOrderID: fmt.Sprint(i), MarketID: m, Kind: matching.BuyYes, LimitPrice: 10, Quantity: 1}, lim); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{AgentID: "a", ClientOrderID: "3", MarketID: m, Kind: matching.BuyYes, LimitPrice: 10, Quantity: 1}, lim); !errors.Is(err, repository.ErrTooManyOpenOrders) {
		t.Fatalf("open order limit: %v", err)
	}
	if _, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{AgentID: "a", ClientOrderID: "4", MarketID: m, Kind: matching.BuyYes, LimitPrice: 10, Quantity: 101}, lim); !errors.Is(err, repository.ErrInvalid) {
		t.Fatalf("quantity limit: %v", err)
	}
	if err := repo.CloseBook(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{AgentID: "a", ClientOrderID: "5", MarketID: m, Kind: matching.BuyYes, LimitPrice: 10, Quantity: 1}, repository.Limits{}); !errors.Is(err, repository.ErrMarketNotOpen) {
		t.Fatalf("closed market traded: %v", err)
	}
	if a := balance(t, repo, "a"); a.Held != 0 {
		t.Fatalf("close did not release: %+v", a)
	}
	assertInvariants(t, repo)
}

func TestSelfTradeCancelsResting(t *testing.T) {
	repo, m := setup(t, "a")
	resting, _ := place(t, repo, "a", m, matching.BuyYes, 50, 5)
	_, trades := place(t, repo, "a", m, matching.BuyNo, 50, 5)
	if len(trades) != 0 {
		t.Fatalf("self trade executed")
	}
	orders, _ := repo.ListOrders(context.Background(), "a", "cancelled", 10)
	if len(orders) != 1 || orders[0].ID != resting.ID || orders[0].CancelReason != "self_trade" {
		t.Fatalf("resting order not self-cancelled: %+v", orders)
	}
	assertInvariants(t, repo)
}

func TestSettlement(t *testing.T) {
	for _, outcome := range []string{events.OutcomeYes, events.OutcomeNo, events.OutcomeInvalid} {
		t.Run(outcome, func(t *testing.T) {
			repo, m := setup(t, "a", "b")
			place(t, repo, "a", m, matching.BuyYes, 70, 10)
			place(t, repo, "b", m, matching.BuyNo, 30, 10)
			place(t, repo, "a", m, matching.BuyYes, 10, 5) // resting, cancelled at resolve
			s, err := repo.Resolve(context.Background(), m, outcome, repository.BondResult{}, 1)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string][2]int64{
				events.OutcomeYes:     {stake - 700 + 1000, stake - 300},
				events.OutcomeNo:      {stake - 700, stake - 300 + 1000},
				events.OutcomeInvalid: {stake - 700 + 500, stake - 300 + 500},
			}[outcome]
			if a, b := balance(t, repo, "a"), balance(t, repo, "b"); a.Available != want[0] || b.Available != want[1] || a.Held != 0 {
				t.Fatalf("payout a=%+v b=%+v want %v", a, b, want)
			}
			if s == nil || s.Paid != 1000 || s.Positions != 2 {
				t.Fatalf("summary %+v", s)
			}
			// Resolving again pays nothing more.
			if _, err := repo.Resolve(context.Background(), m, events.OutcomeYes, repository.BondResult{}, 1); err != nil {
				t.Fatal(err)
			}
			if a := balance(t, repo, "a"); a.Available != want[0] {
				t.Fatalf("paid twice: %+v", a)
			}
			assertInvariants(t, repo)
		})
	}
}

// TestConcurrentRandomTrading hammers one market from many goroutines with
// random orders and cancels, then checks every invariant and that money was
// conserved through settlement.
func TestConcurrentRandomTrading(t *testing.T) {
	agents := make([]string, 20)
	for i := range agents {
		agents[i] = fmt.Sprintf("agent%02d", i)
	}
	repo, m := setup(t, agents...)
	ctx := context.Background()
	kinds := []matching.Kind{matching.BuyYes, matching.BuyNo, matching.SellYes, matching.SellNo}

	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[string]int{}
	for w, a := range agents {
		wg.Add(1)
		go func(w int, a string) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			var mine []string
			for i := 0; i < 150; i++ {
				if len(mine) > 0 && r.Intn(5) == 0 {
					id := mine[r.Intn(len(mine))]
					if _, err := repo.CancelOrder(ctx, a, id); err != nil {
						t.Errorf("cancel: %v", err)
					}
					continue
				}
				o, trades, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{
					AgentID: a, ClientOrderID: fmt.Sprintf("%s-%d", a, i), MarketID: m,
					Kind: kinds[r.Intn(4)], LimitPrice: int64(35 + r.Intn(31)), Quantity: int64(1 + r.Intn(20)),
				}, repository.Limits{})
				mu.Lock()
				switch {
				case err == nil:
					counts["placed"]++
					counts["trades"] += len(trades)
					mine = append(mine, o.ID)
				case errors.Is(err, repository.ErrInsufficientShares), errors.Is(err, repository.ErrInsufficientFunds):
					counts["rejected"]++
				default:
					t.Errorf("place: %v", err)
				}
				mu.Unlock()
			}
		}(w, a)
	}
	wg.Wait()
	t.Logf("placed=%d trades=%d rejected=%d", counts["placed"], counts["trades"], counts["rejected"])
	if counts["trades"] == 0 {
		t.Fatal("no trades happened")
	}
	assertInvariants(t, repo)

	if _, err := repo.Resolve(ctx, m, events.OutcomeYes, repository.BondResult{}, 7); err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, a := range agents {
		acc := balance(t, repo, a)
		if acc.Held != 0 {
			t.Errorf("%s still holds %d", a, acc.Held)
		}
		total += acc.Available
	}
	if total != int64(len(agents))*stake {
		t.Fatalf("credits not conserved: %d", total)
	}
	assertInvariants(t, repo)
}

func TestBonds(t *testing.T) {
	cases := []struct {
		name, final  string
		dispute      bool
		wantP, wantD int64
	}{
		{"undisputed", events.OutcomeYes, false, stake, stake},
		{"disputer right", events.OutcomeNo, true, stake - 500, stake + 500},
		{"disputer wrong", events.OutcomeYes, true, stake + 500, stake - 500},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			repo, m := setup(t, "p", "d")
			ctx := context.Background()
			for i := 0; i < 2; i++ { // second call is a retry
				if err := repo.PostBond(ctx, m, "p", repository.Proposer, 500); err != nil {
					t.Fatal(err)
				}
			}
			if a := balance(t, repo, "p"); a.Held != 500 || a.Available != stake-500 {
				t.Fatalf("bond held twice or not at all: %+v", a)
			}
			br := repository.BondResult{ProposerID: "p", Proposed: events.OutcomeYes}
			if c.dispute {
				if err := repo.PostBond(ctx, m, "d", repository.Disputer, 500); err != nil {
					t.Fatal(err)
				}
				br.DisputerID = "d"
			}
			assertInvariants(t, repo)
			if _, err := repo.Resolve(ctx, m, c.final, br, 10); err != nil {
				t.Fatal(err)
			}
			if p, d := balance(t, repo, "p"), balance(t, repo, "d"); p.Available != c.wantP || d.Available != c.wantD || p.Held != 0 || d.Held != 0 {
				t.Fatalf("p=%+v d=%+v", p, d)
			}
			assertInvariants(t, repo)
		})
	}
}

// Registrations all post against the treasury at once. A regression test for
// a lock-mode bug: FOR UPDATE on accounts conflicted with the foreign-key
// locks that ledger-line inserts take, and concurrent grants deadlocked.
func TestConcurrentRegistrations(t *testing.T) {
	repo, _ := setup(t)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				if _, err := repo.OpenAccount(context.Background(), fmt.Sprintf("r%02d", i), stake); err != nil {
					t.Errorf("open: %v", err)
				}
			}
		}(i)
	}
	wg.Wait()
	assertInvariants(t, repo)
}

// An order that would cross more resting orders than one transaction matches
// cancels its remainder instead of resting on a crossed book.
func TestCrossingLimitNeverLeavesTheBookCrossed(t *testing.T) {
	old := repository.MaxCrossingOrders
	repository.MaxCrossingOrders = 2
	defer func() { repository.MaxCrossingOrders = old }()
	repo, m := setup(t, "a", "b")
	for i := 0; i < 3; i++ {
		place(t, repo, "a", m, matching.BuyNo, 50, 1) // asks at YES 50
	}
	o, trades := place(t, repo, "b", m, matching.BuyYes, 60, 5)
	if len(trades) != 2 || o.Status != "cancelled" || o.CancelReason != "crossing_limit" {
		t.Fatalf("trades=%d order=%+v", len(trades), o)
	}
	b, _ := repo.GetBook(context.Background(), m, 10)
	if len(b.Bids) > 0 && len(b.Asks) > 0 && b.Bids[0].Price >= b.Asks[0].Price {
		t.Fatalf("book crossed: %+v / %+v", b.Bids, b.Asks)
	}
	assertInvariants(t, repo)
}

// TestGroupCommitKeepsOrdersIndependent fires many placements at one market
// at once, so they share transactions: a rejected order must not affect the
// others, and copies of one order must still create it exactly once.
func TestGroupCommitKeepsOrdersIndependent(t *testing.T) {
	agents := []string{"rich", "seller", "poor"}
	repo, m := setup(t, agents...)
	ctx := context.Background()
	// "poor" spends almost everything, so its later buys are rejected.
	place(t, repo, "poor", m, matching.BuyYes, 99, stake/99)

	var wg sync.WaitGroup
	var mu sync.Mutex
	created, rejected, placed := 0, 0, 0
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			in := repository.PlaceInput{AgentID: "rich", ClientOrderID: "same", MarketID: m, Kind: matching.BuyYes, LimitPrice: 40, Quantity: 5}
			switch i % 3 {
			case 1:
				in = repository.PlaceInput{AgentID: "poor", ClientOrderID: fmt.Sprintf("p%d", i), MarketID: m, Kind: matching.BuyNo, LimitPrice: 50, Quantity: 10}
			case 2:
				in = repository.PlaceInput{AgentID: "seller", ClientOrderID: fmt.Sprintf("s%d", i), MarketID: m, Kind: matching.BuyNo, LimitPrice: 55, Quantity: 1}
			}
			_, _, c, err := repo.PlaceOrder(ctx, in, repository.Limits{})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil && in.ClientOrderID == "same":
				if c {
					created++
				}
			case err == nil:
				placed++
			case errors.Is(err, repository.ErrInsufficientFunds) && in.AgentID == "poor":
				rejected++
			default:
				t.Errorf("place %s: %v", in.ClientOrderID, err)
			}
		}(i)
	}
	wg.Wait()
	if created != 1 {
		t.Fatalf("the repeated order was created %d times, want 1", created)
	}
	if rejected != 21 || placed != 21 {
		t.Fatalf("rejected=%d placed=%d, want 21 and 21", rejected, placed)
	}
	assertInvariants(t, repo)
}
