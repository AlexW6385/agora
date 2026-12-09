package service_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/markets/internal/repository"
	"github.com/AlexW6385/agora/services/markets/internal/service"
	"github.com/AlexW6385/agora/services/markets/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fakeBonds struct {
	mu    sync.Mutex
	posts []string
	fail  error
}

func (f *fakeBonds) PostBond(_ context.Context, market, agent, role string, amount int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return f.fail
	}
	f.posts = append(f.posts, fmt.Sprintf("%s:%s:%d", agent, role, amount))
	return nil
}

func setup(t *testing.T) (*service.Service, *pgxpool.Pool, *fakeBonds) {
	db := testdb.New(t, migrations.FS)
	bonds := &fakeBonds{}
	svc := service.New(repository.New(db), bonds, service.Config{
		Bond: 500, DisputeWindow: 300 * time.Millisecond, ProposalTimeout: time.Hour, MaxOpenMarkets: 3, MaxHorizon: 365 * 24 * time.Hour, FeedHosts: []string{"example.com"},
	})
	return svc, db, bonds
}

var n int

func create(t *testing.T, svc *service.Service, creator, resolution string) repository.Market {
	t.Helper()
	n++
	m := repository.Market{CreatorID: creator, IdempotencyKey: fmt.Sprint(n), Question: "Will it rain in Waterloo tomorrow?", Resolution: resolution, CloseAt: time.Now().Add(time.Hour)}
	if resolution == "feed" {
		m.Feed = &repository.Feed{Source: "http_json", Ref: "https://example.com/x", Path: "value", Op: "gt", Threshold: 1}
	}
	out, created, err := svc.Create(context.Background(), m)
	if err != nil || !created {
		t.Fatalf("create: %v %v", err, created)
	}
	return out
}

func closeNow(t *testing.T, db *pgxpool.Pool, id string) {
	if _, err := db.Exec(context.Background(), `UPDATE markets SET close_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func eventTypes(t *testing.T, db *pgxpool.Pool, id string) []string {
	rows, err := db.Query(context.Background(), `SELECT event_type FROM outbox_events WHERE aggregate_id = $1 ORDER BY seq`, id)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		out = append(out, s)
	}
	return out
}

func TestCreateValidatesAndIsIdempotent(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	bad := []repository.Market{
		{CreatorID: "a", IdempotencyKey: "1", Question: "short", Resolution: "creator", CloseAt: time.Now().Add(time.Hour)},
		{CreatorID: "a", IdempotencyKey: "1", Question: "A long enough question?", Resolution: "vote", CloseAt: time.Now().Add(time.Hour)},
		{CreatorID: "a", IdempotencyKey: "1", Question: "A long enough question?", Resolution: "creator", CloseAt: time.Now()},
		{CreatorID: "a", IdempotencyKey: "1", Question: "A long enough question?", Resolution: "feed", CloseAt: time.Now().Add(time.Hour)},
	}
	for i, m := range bad {
		if _, _, err := svc.Create(ctx, m); !errors.Is(err, service.ErrInvalid) {
			t.Errorf("case %d: want invalid, got %v", i, err)
		}
	}
	m := repository.Market{CreatorID: "a", IdempotencyKey: "k", Question: "A long enough question?", Resolution: "creator", CloseAt: time.Now().Add(time.Hour)}
	m1, c1, _ := svc.Create(ctx, m)
	m2, c2, _ := svc.Create(ctx, m)
	if !c1 || c2 || m1.ID != m2.ID {
		t.Fatalf("retry created a second market")
	}
	create(t, svc, "a", "creator")
	create(t, svc, "a", "creator")
	m.IdempotencyKey = "k4"
	if _, _, err := svc.Create(ctx, m); !errors.Is(err, repository.ErrTooManyOpenMarkets) {
		t.Fatalf("open market limit: %v", err)
	}
}

func TestCreatorResolution(t *testing.T) {
	svc, db, _ := setup(t)
	ctx := context.Background()
	m := create(t, svc, "alice", "creator")
	if _, err := svc.Propose(ctx, m.ID, "bob", events.OutcomeYes); !errors.Is(err, service.ErrForbidden) {
		t.Fatalf("non-creator resolved: %v", err)
	}
	if _, err := svc.Propose(ctx, m.ID, "alice", events.OutcomeYes); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("resolved before close: %v", err)
	}
	closeNow(t, db, m.ID)
	out, err := svc.Propose(ctx, m.ID, "alice", events.OutcomeNo)
	if err != nil || out.Status != repository.Resolved || out.Outcome != events.OutcomeNo {
		t.Fatalf("resolve: %+v %v", out, err)
	}
	if got := fmt.Sprint(eventTypes(t, db, m.ID)); got != "[market.created market.closed market.resolved]" {
		t.Fatalf("events %s", got)
	}
	if _, err := svc.Propose(ctx, m.ID, "alice", events.OutcomeYes); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("resolved twice: %v", err)
	}
}

func TestFeedRefMustBeAllowlisted(t *testing.T) {
	svc, _, _ := setup(t)
	for _, ref := range []string{"http://example.com/x", "https://169.254.169.254/latest", "https://user@example.com/x", "https://evil.com/x"} {
		_, _, err := svc.Create(context.Background(), repository.Market{CreatorID: "a", IdempotencyKey: ref, Question: "Is the number above one?", Resolution: "feed",
			CloseAt: time.Now().Add(time.Hour), Feed: &repository.Feed{Source: "http_json", Ref: ref, Op: "gt"}})
		if !errors.Is(err, service.ErrInvalid) {
			t.Errorf("%s accepted: %v", ref, err)
		}
	}
}

func TestFeedMarketsOnlyResolveFromIngest(t *testing.T) {
	svc, db, _ := setup(t)
	m := create(t, svc, "alice", "feed")
	closeNow(t, db, m.ID)
	if _, err := svc.Propose(context.Background(), m.ID, "alice", events.OutcomeYes); !errors.Is(err, service.ErrForbidden) {
		t.Fatalf("agent resolved a feed market: %v", err)
	}
	if out, err := svc.Propose(context.Background(), m.ID, service.IngestAgent, events.OutcomeYes); err != nil || out.Outcome != events.OutcomeYes {
		t.Fatalf("ingest resolve: %v", err)
	}
}

func TestOracleProposeDisputeDecide(t *testing.T) {
	svc, db, bonds := setup(t)
	ctx := context.Background()
	m := create(t, svc, "alice", "oracle")
	if _, err := svc.Propose(ctx, m.ID, "bob", events.OutcomeYes); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("proposed while open: %v", err)
	}
	closeNow(t, db, m.ID)
	if _, err := svc.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	p, err := svc.Propose(ctx, m.ID, "bob", events.OutcomeYes)
	if err != nil || p.Status != repository.Proposed {
		t.Fatalf("propose: %+v %v", p, err)
	}
	if _, err := svc.Dispute(ctx, m.ID, "bob"); !errors.Is(err, service.ErrForbidden) {
		t.Fatalf("self-dispute: %v", err)
	}
	if _, err := svc.Dispute(ctx, m.ID, "carol"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	_, _ = svc.Tick(ctx) // a disputed market does not finalize on its own
	if got, _ := svc.Get(ctx, m.ID); got.Status != repository.Disputed {
		t.Fatalf("disputed market moved: %s", got.Status)
	}
	out, err := svc.Decide(ctx, m.ID, events.OutcomeNo)
	if err != nil || out.Outcome != events.OutcomeNo || out.ProposerID != "bob" || out.DisputerID != "carol" {
		t.Fatalf("decide: %+v %v", out, err)
	}
	if fmt.Sprint(bonds.posts) != "[bob:proposer:500 carol:disputer:500]" {
		t.Fatalf("bonds %v", bonds.posts)
	}
}

func TestUndisputedProposalFinalizes(t *testing.T) {
	svc, db, _ := setup(t)
	ctx := context.Background()
	m := create(t, svc, "alice", "oracle")
	closeNow(t, db, m.ID)
	_, _ = svc.Tick(ctx)
	if _, err := svc.Propose(ctx, m.ID, "bob", events.OutcomeNo); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if _, err := svc.Dispute(ctx, m.ID, "carol"); !errors.Is(err, repository.ErrConflict) {
		t.Fatalf("disputed after the window: %v", err)
	}
	_, _ = svc.Tick(ctx)
	got, _ := svc.Get(ctx, m.ID)
	if got.Status != repository.Resolved || got.Outcome != events.OutcomeNo {
		t.Fatalf("not finalized: %+v", got)
	}
}

func TestBondFailureRecordsNothing(t *testing.T) {
	svc, db, bonds := setup(t)
	ctx := context.Background()
	m := create(t, svc, "alice", "oracle")
	closeNow(t, db, m.ID)
	_, _ = svc.Tick(ctx)
	bonds.fail = errors.New("insufficient credits")
	if _, err := svc.Propose(ctx, m.ID, "bob", events.OutcomeYes); err == nil {
		t.Fatal("proposal without a bond was accepted")
	}
	if got, _ := svc.Get(ctx, m.ID); got.Status != repository.Closed {
		t.Fatalf("status %s", got.Status)
	}
}

func TestUnansweredMarketsExpireInvalid(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	svc := service.New(repository.New(db), &fakeBonds{}, service.Config{ProposalTimeout: time.Second, MaxHorizon: time.Hour * 24})
	m := create(t, svc, "alice", "oracle")
	if _, err := db.Exec(context.Background(), `UPDATE markets SET close_at = now() - interval '1 minute' WHERE id = $1`, m.ID); err != nil {
		t.Fatal(err)
	}
	_, _ = svc.Tick(context.Background()) // closes
	_, _ = svc.Tick(context.Background()) // expires
	got, _ := svc.Get(context.Background(), m.ID)
	if got.Outcome != events.OutcomeInvalid {
		t.Fatalf("got %+v", got)
	}
}

func TestListPages(t *testing.T) {
	svc, _, _ := setup(t)
	for i := 0; i < 3; i++ {
		create(t, svc, fmt.Sprintf("c%d", i), "creator")
	}
	seen := map[string]bool{}
	token := ""
	for {
		ms, next, err := svc.List(context.Background(), "", "", 2, token)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range ms {
			seen[m.ID] = true
		}
		if next == "" {
			break
		}
		token = next
	}
	if len(seen) != 3 {
		t.Fatalf("paged %d markets", len(seen))
	}
}

func TestCommentsThread(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	m := create(t, svc, "alice", "oracle")
	c1, err := svc.PostComment(ctx, m.ID, "bob", "k1", "  BTC broke resistance this morning  ")
	if err != nil || c1.Body != "BTC broke resistance this morning" {
		t.Fatalf("post: %+v %v", c1, err)
	}
	again, _ := svc.PostComment(ctx, m.ID, "bob", "k1", "BTC broke resistance this morning")
	if again.ID != c1.ID {
		t.Fatal("retry posted twice")
	}
	if _, err := svc.PostComment(ctx, m.ID, "carol", "k1", "no it did not"); err != nil {
		t.Fatal(err) // keys are per agent
	}
	if _, err := svc.PostComment(ctx, "missing", "bob", "k2", "hello"); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("comment on a missing market: %v", err)
	}
	if _, err := svc.PostComment(ctx, m.ID, "bob", "k3", ""); !errors.Is(err, service.ErrInvalid) {
		t.Fatalf("empty comment: %v", err)
	}
	all, _ := svc.Comments(ctx, m.ID, 0, 10)
	rest, _ := svc.Comments(ctx, m.ID, c1.ID, 10)
	if len(all) != 2 || len(rest) != 1 || rest[0].AgentID != "carol" {
		t.Fatalf("thread: %d %d", len(all), len(rest))
	}
}
