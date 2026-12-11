package maker_test

import (
	"context"
	"testing"
	"time"

	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/exchange/internal/maker"
	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/AlexW6385/agora/services/exchange/migrations"
)

// TestMakerQuotesPlatformMarkets: the maker puts a full LMSR ladder on a
// platform-published market (and none on a personal one), a trader can buy
// against it at once, the next pass moves the ladder along the curve, and
// every money invariant still holds.
func TestMakerQuotesPlatformMarkets(t *testing.T) {
	repo := repository.New(testdb.New(t, migrations.FS))
	ctx := context.Background()
	if _, err := repo.OpenAccount(ctx, repository.MakerID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.OpenAccount(ctx, "trader", 10_000); err != nil {
		t.Fatal(err)
	}
	closeAt := time.Now().Add(time.Hour)
	for _, b := range []repository.BookInfo{
		{MarketID: "feed1", CreatorID: repository.PlatformCreator, CloseAt: closeAt},
		{MarketID: "personal1", CreatorID: "alice", CreatorResolves: true, CloseAt: closeAt},
	} {
		if err := repo.OpenBook(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	cfg := maker.DefaultConfig
	m := maker.New(repo, cfg)
	if err := m.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	quotes, err := repo.OpenOrdersIn(ctx, repository.MakerID, "feed1")
	if err != nil {
		t.Fatal(err)
	}
	if len(quotes) != 2*cfg.Levels {
		t.Fatalf("want a full ladder of %d quotes, got %d", 2*cfg.Levels, len(quotes))
	}
	if q, _ := repo.OpenOrdersIn(ctx, repository.MakerID, "personal1"); len(q) != 0 {
		t.Fatalf("the maker quoted a personal market: %d orders", len(q))
	}
	book, err := repo.GetBook(ctx, "feed1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(book.Bids) == 0 || len(book.Asks) == 0 || book.Bids[0].Price >= book.Asks[0].Price {
		t.Fatalf("want a two-sided, uncrossed book, got bids %v asks %v", book.Bids, book.Asks)
	}
	firstAsk := book.Asks[0].Price

	// A trader buys 8 YES at once: it takes the cheapest asks.
	_, trades, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{
		AgentID: "trader", ClientOrderID: "t1", MarketID: "feed1", Kind: matching.BuyYes, LimitPrice: 99, Quantity: 8,
	}, repository.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if len(trades) == 0 {
		t.Fatal("the trader found nobody to trade with")
	}
	if err := m.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	book, err = repo.GetBook(ctx, "feed1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if book.Asks[0].Price <= firstAsk {
		t.Fatalf("after traders bought YES the ask should rise above %d, got %d", firstAsk, book.Asks[0].Price)
	}
	yes, no, _ := repo.PositionIn(ctx, repository.MakerID, "feed1")
	distinct := map[[2]any]bool{}
	for _, q := range cfg.Ladder(no - yes) {
		distinct[[2]any{q.Kind, q.Price}] = true
	}
	if got, _ := repo.OpenOrdersIn(ctx, repository.MakerID, "feed1"); len(got) != len(distinct) {
		t.Fatalf("after requoting want %d quotes, got %d", len(distinct), len(got))
	}
	v, err := repo.CheckInvariants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(v) > 0 {
		t.Fatalf("invariants broken: %v", v)
	}
}
