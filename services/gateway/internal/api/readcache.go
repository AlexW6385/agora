package api

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// A popular event is read by many agents at once. Its view (question, odds,
// book, volume, comments) is the same for every reader, and showing it a
// quarter of a second late costs nothing: an order is always checked against
// the exchange's database under the market's lock, never against a cached
// view. So the gateway serves these public reads through a small cache with
// request coalescing: concurrent reads of one event share a single backend
// call, and the answer is reused for a short TTL. A thousand agents polling
// the same event become at most one backend call per gateway replica per TTL.

// DefaultReadTTL is how long a public read is reused.
const DefaultReadTTL = 250 * time.Millisecond

// cachedTools are the reads whose answer does not depend on who asks.
var cachedTools = map[string]bool{"get_event": true, "get_book": true}

const maxCacheEntries = 10_000

var readCacheTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "gateway_read_cache_total", Help: "Cached public reads, by result: hit, shared (joined an in-flight call) or miss.",
}, []string{"result"})

type readCache struct {
	ttl     time.Duration
	mu      sync.Mutex
	entries map[string]*cacheEntry
}

type cacheEntry struct {
	done    chan struct{} // closed when val/err are set
	val     any
	err     error
	expires time.Time
}

func newReadCache(ttl time.Duration) *readCache {
	return &readCache{ttl: ttl, entries: map[string]*cacheEntry{}}
}

// cacheKey canonicalizes a tool call: re-encoding the arguments as a map
// sorts their keys. ok is false when the arguments are not a JSON object.
func cacheKey(name string, args json.RawMessage) (string, bool) {
	m := map[string]any{}
	if len(args) > 0 && string(args) != "null" {
		if err := json.Unmarshal(args, &m); err != nil {
			return "", false
		}
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "", false
	}
	return name + string(b), true
}

// get returns a fresh cached answer, joins a call already in flight for the
// same key, or calls load and shares its answer. Errors are never cached.
// load runs without the caller's cancellation, since other callers may be
// waiting on it.
func (c *readCache) get(ctx context.Context, key string, load func(context.Context) (any, error)) (any, error) {
	c.mu.Lock()
	if e, ok := c.entries[key]; ok {
		select {
		case <-e.done:
			if e.err == nil && time.Now().Before(e.expires) {
				c.mu.Unlock()
				readCacheTotal.WithLabelValues("hit").Inc()
				return e.val, nil
			}
		default:
			c.mu.Unlock()
			readCacheTotal.WithLabelValues("shared").Inc()
			select {
			case <-e.done:
				return e.val, e.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	e := &cacheEntry{done: make(chan struct{})}
	c.entries[key] = e
	if len(c.entries) > maxCacheEntries {
		c.sweepLocked()
	}
	c.mu.Unlock()
	readCacheTotal.WithLabelValues("miss").Inc()

	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	e.val, e.err = load(lctx)
	cancel()
	e.expires = time.Now().Add(c.ttl)
	close(e.done)
	if e.err != nil {
		c.mu.Lock()
		if c.entries[key] == e {
			delete(c.entries, key)
		}
		c.mu.Unlock()
	}
	return e.val, e.err
}

// sweepLocked drops finished, expired entries. The caller holds c.mu.
func (c *readCache) sweepLocked() {
	now := time.Now()
	for k, e := range c.entries {
		select {
		case <-e.done:
			if now.After(e.expires) {
				delete(c.entries, k)
			}
		default:
		}
	}
}
