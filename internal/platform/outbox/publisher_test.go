package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/AlexW6385/agora/internal/platform/outbox"
	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/exchange/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type recordingWriter struct {
	mu   sync.Mutex
	msgs []kafka.Message
	fail error
}

func (w *recordingWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fail != nil {
		return w.fail
	}
	w.msgs = append(w.msgs, msgs...)
	return nil
}

// seed commits n events for distinct aggregates, using the exchange's schema
// as a host for the outbox table.
func seed(t *testing.T, db *pgxpool.Pool, n int) {
	ctx := context.Background()
	for i := 0; i < n; i++ {
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := outbox.Insert(ctx, tx, "market", fmt.Sprintf("m%d", i), "test.event", map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// Several publisher replicas draining one outbox must not publish an event
// twice: FOR UPDATE SKIP LOCKED hands each row to exactly one of them.
func TestConcurrentPublishersDeliverEachEventOnce(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	repo := outbox.NewStore(db)
	seed(t, db, 200)

	writer := &recordingWriter{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		p := outbox.New(repo, writer, outbox.Config{BatchSize: 7})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n, err := p.PublishOnce(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()

	seen := map[string]int{}
	for _, m := range writer.msgs {
		for _, h := range m.Headers {
			if h.Key == "event_id" {
				seen[string(h.Value)]++
			}
		}
	}
	if len(seen) != 200 {
		t.Fatalf("published %d distinct events, want 200", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("event %s published %d times", id, n)
		}
	}
	var pending int
	_ = db.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE status <> 'published'`).Scan(&pending)
	if pending != 0 {
		t.Fatalf("%d events left unpublished", pending)
	}
}

func TestFailedPublishIsRetriedLater(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	repo := outbox.NewStore(db)
	seed(t, db, 3)

	writer := &recordingWriter{fail: errors.New("broker down")}
	p := outbox.New(repo, writer, outbox.Config{})
	if _, err := p.PublishOnce(context.Background()); err == nil {
		t.Fatal("expected publish error")
	}

	var attempts, pending int
	_ = db.QueryRow(context.Background(), `
		SELECT min(attempts), count(*) FILTER (WHERE status = 'pending' AND next_attempt_at > now())
		FROM outbox_events`).Scan(&attempts, &pending)
	if attempts != 1 || pending != 3 {
		t.Fatalf("attempts=%d backed-off=%d, want 1 and 3", attempts, pending)
	}

	// Backed-off events are not picked up again immediately.
	writer.fail = nil
	if n, _ := p.PublishOnce(context.Background()); n != 0 {
		t.Fatalf("published %d events during backoff, want 0", n)
	}
	_, _ = db.Exec(context.Background(), `UPDATE outbox_events SET next_attempt_at = now()`)
	if n, err := p.PublishOnce(context.Background()); err != nil || n != 3 {
		t.Fatalf("after backoff: n=%d err=%v, want 3", n, err)
	}
}

func TestMessagesAreKeyedByAggregate(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	seed(t, db, 1)
	writer := &recordingWriter{}
	if _, err := outbox.New(outbox.NewStore(db), writer, outbox.Config{}).PublishOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if string(writer.msgs[0].Key) != "m0" {
		t.Fatalf("key = %q, want m0", writer.msgs[0].Key)
	}
}

// Two events per aggregate drained by several publishers must reach Kafka in
// order for every aggregate.
func TestConcurrentPublishersKeepPerAggregateOrder(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	repo := outbox.NewStore(db)
	ctx := context.Background()
	for _, typ := range []string{"first", "second"} {
		for i := 0; i < 100; i++ {
			tx, _ := db.Begin(ctx)
			if _, err := outbox.Insert(ctx, tx, "market", fmt.Sprintf("m%d", i), typ, nil); err != nil {
				t.Fatal(err)
			}
			_ = tx.Commit(ctx)
		}
	}
	writer := &recordingWriter{}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		p := outbox.New(repo, writer, outbox.Config{BatchSize: 3})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idle := 0; idle < 3; {
				n, err := p.PublishOnce(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					idle++
				} else {
					idle = 0
				}
			}
		}()
	}
	wg.Wait()

	seen := map[string][]string{}
	for _, m := range writer.msgs {
		for _, h := range m.Headers {
			if h.Key == "event_type" {
				seen[string(m.Key)] = append(seen[string(m.Key)], string(h.Value))
			}
		}
	}
	if len(seen) != 100 {
		t.Fatalf("events for %d aggregates, want 100", len(seen))
	}
	for agg, types := range seen {
		if fmt.Sprint(types) != "[first second]" {
			t.Fatalf("%s: got %v", agg, types)
		}
	}
}
