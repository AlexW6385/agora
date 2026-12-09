package resolver

import (
	"context"
	"errors"
	"testing"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"google.golang.org/grpc"
)

type fakeMarkets struct {
	markets  []*marketsv1.Market
	proposed map[string]string
}

func (f *fakeMarkets) ListMarkets(context.Context, *marketsv1.ListMarketsRequest, ...grpc.CallOption) (*marketsv1.ListMarketsResponse, error) {
	return &marketsv1.ListMarketsResponse{Markets: f.markets}, nil
}

func (f *fakeMarkets) ProposeOutcome(_ context.Context, in *marketsv1.ProposeOutcomeRequest, _ ...grpc.CallOption) (*marketsv1.Market, error) {
	if in.AgentId != Agent {
		return nil, errors.New("wrong identity")
	}
	f.proposed[in.MarketId] = in.Outcome
	return &marketsv1.Market{}, nil
}

type fakeReader map[string]struct {
	v   float64
	err error
}

func (f fakeReader) Read(_ context.Context, s feed.Spec) (float64, error) {
	r := f[s.Ref]
	return r.v, r.err
}

func TestResolvesFeedMarkets(t *testing.T) {
	m := &fakeMarkets{proposed: map[string]string{}, markets: []*marketsv1.Market{
		{Id: "up", Resolution: "feed", Feed: &marketsv1.Feed{Source: "http_json", Ref: "a", Op: "gt", Threshold: 10}},
		{Id: "down", Resolution: "feed", Feed: &marketsv1.Feed{Source: "http_json", Ref: "b", Op: "gt", Threshold: 10}},
		{Id: "flaky", Resolution: "feed", Feed: &marketsv1.Feed{Source: "http_json", Ref: "c", Op: "gt"}},
		{Id: "broken", Resolution: "feed", Feed: &marketsv1.Feed{Source: "http_json", Ref: "d", Op: "gt"}},
		{Id: "human", Resolution: "creator"},
	}}
	r := New(m, fakeReader{
		"a": {v: 11}, "b": {v: 9},
		"c": {err: &feed.StatusError{Code: 503}},
		"d": {err: feed.ErrNoValue},
	}, 2, 0)
	n, err := r.Once(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 || m.proposed["up"] != "YES" || m.proposed["down"] != "NO" || m.proposed["broken"] != "INVALID" {
		t.Fatalf("n=%d proposed=%v", n, m.proposed)
	}
	if _, ok := m.proposed["flaky"]; ok {
		t.Fatal("unavailable feed was resolved")
	}
}
