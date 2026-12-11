package repository_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
)

// TestThroughput measures order placement straight against Postgres, with
// no network hops in front: the engine's own capacity.
//
//	EXCHANGE_BENCH=1 BENCH_MARKETS=20 BENCH_WORKERS=32 go test -run Throughput -v ./services/exchange/internal/repository/
//
// BENCH_BATCH=1 turns group commit off (one order per transaction).
func TestThroughput(t *testing.T) {
	if os.Getenv("EXCHANGE_BENCH") == "" {
		t.Skip("set EXCHANGE_BENCH=1")
	}
	env := func(k string, d int) int {
		if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
			return v
		}
		return d
	}
	nMarkets, workers, nAgents := env("BENCH_MARKETS", 20), env("BENCH_WORKERS", 32), env("BENCH_AGENTS", 200)
	dur := time.Duration(env("BENCH_SECONDS", 20)) * time.Second
	agents := make([]string, nAgents)
	for i := range agents {
		agents[i] = fmt.Sprintf("a%03d", i)
	}
	repo, _ := setup(t, agents...)
	repo.SetMaxBatch(env("BENCH_BATCH", repository.DefaultMaxBatch))
	ctx := context.Background()
	markets := make([]string, nMarkets)
	for i := range markets {
		markets[i] = fmt.Sprintf("bench%02d", i)
		if err := repo.OpenBook(ctx, repository.BookInfo{MarketID: markets[i], CreatorID: "c", CloseAt: time.Now().Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}
	kinds := []matching.Kind{matching.BuyYes, matching.BuyNo, matching.SellYes, matching.SellNo}
	var placed, fills, rejected atomic.Int64
	lat := make([][]time.Duration, workers)
	stop := time.Now().Add(dur)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for i := 0; time.Now().Before(stop); i++ {
				start := time.Now()
				p := int64(40 + r.Intn(21))
				k := kinds[r.Intn(4)]
				if k == matching.BuyNo || k == matching.SellNo {
					p = 100 - p
				}
				_, trades, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{
					AgentID: agents[r.Intn(nAgents)], ClientOrderID: fmt.Sprintf("%d-%d", w, i),
					MarketID: markets[r.Intn(nMarkets)], Kind: k, LimitPrice: p, Quantity: int64(1 + r.Intn(10)),
				}, repository.Limits{})
				switch {
				case err == nil:
					placed.Add(1)
					fills.Add(int64(len(trades)))
					lat[w] = append(lat[w], time.Since(start))
				case errors.Is(err, repository.ErrInsufficientShares), errors.Is(err, repository.ErrInsufficientFunds):
					rejected.Add(1)
				default:
					t.Errorf("place: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	q := func(p float64) time.Duration { return all[int(float64(len(all)-1)*p)] }
	t.Logf("batch<=%d markets=%d workers=%d: %.0f orders/s accepted, %.0f fills/s, %d rejected (no shares/credits); p50 %s p95 %s p99 %s",
		env("BENCH_BATCH", repository.DefaultMaxBatch), nMarkets, workers, float64(placed.Load())/dur.Seconds(), float64(fills.Load())/dur.Seconds(), rejected.Load(),
		q(.5).Round(10*time.Microsecond), q(.95).Round(10*time.Microsecond), q(.99).Round(10*time.Microsecond))
	assertInvariants(t, repo)
}
