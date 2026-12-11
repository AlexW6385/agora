package repository_test

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
)

// TestBookReadLatency measures reading one market's book (odds, volume, open
// interest, levels, recent trades) after it has seen many trades.
//
//	EXCHANGE_BENCH=1 BENCH_TRADES=5000 go test -run BookReadLatency -v ./services/exchange/internal/repository/
func TestBookReadLatency(t *testing.T) {
	if os.Getenv("EXCHANGE_BENCH") == "" {
		t.Skip("set EXCHANGE_BENCH=1")
	}
	n := 5000
	if v, err := strconv.Atoi(os.Getenv("BENCH_TRADES")); err == nil {
		n = v
	}
	repo, m := setup(t, "buyer", "seller")
	ctx := context.Background()
	for _, a := range []string{"buyer", "seller"} {
		if _, err := repo.Grant(ctx, "bench", a, a, int64(n)*100); err != nil {
			t.Fatal(err)
		}
	}
	// Each pair of orders mints one set: one trade, one more share of volume.
	for i := 0; i < n; i++ {
		for _, o := range []struct {
			agent string
			kind  matching.Kind
		}{{"buyer", matching.BuyYes}, {"seller", matching.BuyNo}} {
			if _, _, _, err := repo.PlaceOrder(ctx, repository.PlaceInput{
				AgentID: o.agent, ClientOrderID: fmt.Sprintf("%s-%d", o.agent, i), MarketID: m,
				Kind: o.kind, LimitPrice: 50, Quantity: 1,
			}, repository.Limits{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	var lat []time.Duration
	for i := 0; i < 300; i++ {
		start := time.Now()
		b, err := repo.GetBook(ctx, m, 10)
		if err != nil {
			t.Fatal(err)
		}
		lat = append(lat, time.Since(start))
		if b.Volume != int64(n) {
			t.Fatalf("volume %d, want %d", b.Volume, n)
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("book read after %d trades: p50 %s p99 %s", n, lat[len(lat)/2].Round(10*time.Microsecond), lat[len(lat)*99/100].Round(10*time.Microsecond))
}
