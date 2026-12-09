package publisher

import (
	"context"
	"errors"
	"testing"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"google.golang.org/grpc"
)

// fakeMarkets dedupes by (creator, idempotency key) like the real service.
type fakeMarkets struct {
	byKey map[string]*marketsv1.CreateMarketRequest
}

func (f *fakeMarkets) CreateMarket(_ context.Context, in *marketsv1.CreateMarketRequest, _ ...grpc.CallOption) (*marketsv1.Market, error) {
	if _, ok := f.byKey[in.IdempotencyKey]; !ok {
		f.byKey[in.IdempotencyKey] = in
	}
	return &marketsv1.Market{Id: in.IdempotencyKey, Question: f.byKey[in.IdempotencyKey].Question}, nil
}

type fakeReader map[string]float64

func (f fakeReader) Read(_ context.Context, s feed.Spec) (float64, error) {
	v, ok := f[s.Ref]
	if !ok {
		return 0, errors.New("down")
	}
	return v, nil
}

func TestDefaultTemplatesParse(t *testing.T) {
	ts, err := Parse(DefaultTemplates)
	if err != nil || len(ts) < 3 {
		t.Fatalf("templates: %d %v", len(ts), err)
	}
}

func TestPublishesOncePerPeriod(t *testing.T) {
	ts, _ := Parse([]byte(`[{"name":"btc","question":"Will Bitcoin trade above ${threshold} USD at {close}?","category":"crypto",
		"every":"24h","close_after":"24h","feed":{"source":"http_json","ref":"https://x/btc","path":"bitcoin.usd","op":"gt"},
		"threshold":{"from_current":true,"round":1000}},
		{"name":"down","question":"Q {threshold}","every":"24h","close_after":"24h",
		"feed":{"source":"http_json","ref":"https://x/down","path":"v","op":"gt"},"threshold":{"from_current":true}}]`))
	m := &fakeMarkets{byKey: map[string]*marketsv1.CreateMarketRequest{}}
	p := New(m, fakeReader{"https://x/btc": 96_800}, ts)
	p.now = func() time.Time { return time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC) }

	for i := 0; i < 3; i++ { // restarts and retries in the same period
		if _, err := p.Once(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.byKey) != 1 {
		t.Fatalf("markets: %d, want 1 (the unavailable source is skipped)", len(m.byKey))
	}
	got := m.byKey["btc:2026-12-09T00:00:00Z"]
	if got == nil || got.Question != "Will Bitcoin trade above $97,000 USD at 2026-12-10 00:00 UTC?" ||
		got.CreatorId != Agent || got.Resolution != "feed" || got.Feed.Threshold != 97_000 {
		t.Fatalf("market: %+v", got)
	}

	p.now = func() time.Time { return time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC) }
	if _, err := p.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(m.byKey) != 2 {
		t.Fatalf("next period should publish a new market: %d", len(m.byKey))
	}
}

func TestNoMarketTooCloseToTheEndOfItsPeriod(t *testing.T) {
	ts, _ := Parse([]byte(`[{"name":"x","question":"Q {threshold}","every":"1h","close_after":"1h",
		"feed":{"source":"http_json","ref":"https://x","path":"v","op":"gt"},"threshold":{"value":5}}]`))
	m := &fakeMarkets{byKey: map[string]*marketsv1.CreateMarketRequest{}}
	p := New(m, fakeReader{}, ts)
	p.now = func() time.Time { return time.Date(2026, 12, 9, 15, 59, 0, 0, time.UTC) }
	if n, _ := p.Once(context.Background()); n != 0 || len(m.byKey) != 0 {
		t.Fatal("published a market closing in a minute")
	}
}
