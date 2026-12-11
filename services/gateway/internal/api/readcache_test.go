package api

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestReadCacheCoalescesAndExpires: many concurrent reads of one key make a
// single backend call; the answer is reused within the TTL, refetched after
// it, and an error is never cached.
func TestReadCacheCoalescesAndExpires(t *testing.T) {
	c := newReadCache(50 * time.Millisecond)
	var calls atomic.Int32
	release := make(chan struct{})
	load := func(context.Context) (any, error) {
		calls.Add(1)
		<-release
		return "view", nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := c.get(context.Background(), "k", load)
			if err != nil || v != "view" {
				t.Errorf("got %v, %v", v, err)
			}
		}()
	}
	time.Sleep(20 * time.Millisecond) // let every reader find the call in flight
	close(release)
	wg.Wait()
	if n := calls.Load(); n != 1 {
		t.Fatalf("100 concurrent reads made %d backend calls, want 1", n)
	}
	if _, _ = c.get(context.Background(), "k", load); calls.Load() != 1 {
		t.Fatal("a read within the TTL went to the backend")
	}
	time.Sleep(60 * time.Millisecond)
	if _, _ = c.get(context.Background(), "k", load); calls.Load() != 2 {
		t.Fatal("a read after the TTL was served stale")
	}

	fail := func(context.Context) (any, error) { calls.Add(1); return nil, errors.New("down") }
	before := calls.Load()
	_, _ = c.get(context.Background(), "e", fail)
	_, _ = c.get(context.Background(), "e", fail)
	if calls.Load()-before != 2 {
		t.Fatal("an error was cached")
	}
}

func TestCacheKeyIgnoresArgumentOrder(t *testing.T) {
	a, _ := cacheKey("get_book", json.RawMessage(`{"market_id":"m","depth":5}`))
	b, _ := cacheKey("get_book", json.RawMessage(`{"depth":5,"market_id":"m"}`))
	if a != b {
		t.Fatalf("%q != %q", a, b)
	}
}
