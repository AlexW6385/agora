package repository

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Group commit for order placement.
//
// Every placement in a market needs that market's row lock, so placements in
// one market run one at a time however many arrive together. Taking the lock,
// writing the book's sequence back and committing is fixed work per
// transaction, and every waiting placement used to hold a database connection
// while it queued on the lock.
//
// Instead, each market has an in-process queue and at most one worker. The
// worker takes everything that is waiting (up to MaxBatch), places all of it
// in one transaction under one lock, commits once and answers each caller.
// Nothing waits on purpose: a lone order is a batch of one, so a quiet market
// pays no extra latency, and batches grow only when orders are already
// queueing behind the lock.
//
// Each order in a batch is placed exactly as if it were alone (placeTx), and
// a rejected order changes nothing, so it cannot affect its neighbours. If
// the transaction fails for any other reason, the batch is rerun one order
// per transaction, so one bad order only ever fails itself. Correctness does
// not depend on the queue: several exchange replicas still serialize on the
// market's row lock, and an order is idempotent by (agent, client_order_id)
// whichever batch it lands in.

// DefaultMaxBatch is how many placements one transaction may carry.
const DefaultMaxBatch = 64

var batchSize = promauto.NewHistogram(prometheus.HistogramOpts{
	Name:    "exchange_place_batch_size",
	Help:    "Orders placed per group-committed transaction.",
	Buckets: []float64{1, 2, 4, 8, 16, 32, 64},
})

type placeReq struct {
	ctx  context.Context
	in   PlaceInput
	lim  Limits
	done chan placeRes
}

type placeRes struct {
	order   Order
	trades  []Trade
	created bool
	err     error
}

type marketQueue struct {
	pending []*placeReq
}

type batcher struct {
	mu       sync.Mutex
	queues   map[string]*marketQueue // a market is present while its worker runs
	maxBatch int
}

// SetMaxBatch sets how many placements one transaction may carry; 1 places
// every order in its own transaction.
func (r *Repository) SetMaxBatch(n int) {
	if n < 1 {
		n = 1
	}
	r.batch.mu.Lock()
	r.batch.maxBatch = n
	r.batch.mu.Unlock()
}

// submit queues an order for its market and waits for its result. If ctx
// ends first the caller gets ctx's error; the order may still be placed, and
// a retry with the same client_order_id returns it.
func (r *Repository) submit(ctx context.Context, in PlaceInput, lim Limits) placeRes {
	req := &placeReq{ctx: ctx, in: in, lim: lim, done: make(chan placeRes, 1)}
	b := &r.batch
	b.mu.Lock()
	q, running := b.queues[in.MarketID]
	if !running {
		q = &marketQueue{}
		b.queues[in.MarketID] = q
	}
	q.pending = append(q.pending, req)
	b.mu.Unlock()
	if !running {
		go r.drain(in.MarketID, q)
	}
	select {
	case res := <-req.done:
		return res
	case <-ctx.Done():
		return placeRes{err: ctx.Err()}
	}
}

// drain is a market's worker: it places whatever is queued, a batch per
// transaction, and exits when the queue is empty.
func (r *Repository) drain(marketID string, q *marketQueue) {
	b := &r.batch
	for {
		b.mu.Lock()
		if len(q.pending) == 0 {
			delete(b.queues, marketID)
			b.mu.Unlock()
			return
		}
		n := min(len(q.pending), b.maxBatch)
		batch := make([]*placeReq, n)
		copy(batch, q.pending)
		q.pending = q.pending[n:]
		b.mu.Unlock()

		live := batch[:0]
		for _, req := range batch {
			if err := req.ctx.Err(); err != nil {
				req.done <- placeRes{err: err}
				continue
			}
			live = append(live, req)
		}
		if len(live) == 0 {
			continue
		}
		batchSize.Observe(float64(len(live)))
		for i, res := range r.placeBatch(live) {
			live[i].done <- res
		}
	}
}

// placeBatch places orders of one market in one transaction and returns one
// result per order, in order.
func (r *Repository) placeBatch(reqs []*placeReq) []placeRes {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res := make([]placeRes, len(reqs))
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		clear(res) // a deadlock retry starts from scratch
		b, err := lockBook(ctx, tx, reqs[0].in.MarketID)
		if err != nil {
			return err
		}
		first := b
		if len(reqs) > 1 {
			if err := lockBatchAccounts(ctx, tx, reqs); err != nil {
				return err
			}
		}
		for i, req := range reqs {
			o, trades, created, err := placeTx(ctx, tx, &b, req.in, req.lim)
			if err != nil {
				if rejection(err) {
					res[i].err = err
					continue
				}
				return err
			}
			res[i] = placeRes{order: o, trades: trades, created: created}
		}
		if b != first {
			if _, err := tx.Exec(ctx, `UPDATE books SET next_seq = $2, last_price = $3, volume = $4, open_interest = $5 WHERE market_id = $1`,
				reqs[0].in.MarketID, b.nextSeq, b.lastPrice, b.volume, b.openInterest); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if len(reqs) == 1 {
			return []placeRes{{err: err}}
		}
		// Something other than a rejection failed: place each order alone, so
		// the failure stays with the order that caused it.
		for i, req := range reqs {
			res[i] = r.placeBatch([]*placeReq{req})[0]
		}
		return res
	}
	for _, x := range res {
		if x.err != nil || !x.created {
			continue
		}
		ordersPlaced.WithLabelValues(string(x.order.Kind)).Inc()
		for _, t := range x.trades {
			tradesTotal.WithLabelValues(string(t.Kind)).Inc()
		}
	}
	return res
}

// rejection reports whether placeTx refused an order before changing
// anything, so the rest of its transaction can go on.
func rejection(err error) bool {
	for _, e := range []error{ErrMarketNotOpen, ErrCreatorCannotTrade, ErrTooManyOpenOrders, ErrInsufficientShares, ErrInsufficientFunds} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// lockBatchAccounts locks, in ID order and up front, every account a batch
// is likely to touch: its agents, the market's escrow and the owners of the
// resting orders its orders can cross. Without it a batch would take account
// locks order by order, out of ID order, and could deadlock with a batch in
// another market. An account this misses (an order crossing deeper than
// expected) is still locked by placeTx; at worst that is a deadlock that
// inTx retries.
func lockBatchAccounts(ctx context.Context, tx pgx.Tx, reqs []*placeReq) error {
	market := reqs[0].in.MarketID
	ids := []string{escrowID(market)}
	maxBid, minAsk := int64(0), int64(100)
	for _, req := range reqs {
		ids = append(ids, req.in.AgentID)
		p := req.in.Kind.BookPrice(req.in.LimitPrice)
		if req.in.Kind.Bid() {
			maxBid = max(maxBid, p)
		} else {
			minAsk = min(minAsk, p)
		}
	}
	rows, err := tx.Query(ctx, `
		(SELECT agent_id FROM orders WHERE market_id = $1 AND status = 'open' AND side = 'ask' AND book_price <= $2
		 ORDER BY book_price ASC, seq ASC LIMIT $4)
		UNION
		(SELECT agent_id FROM orders WHERE market_id = $1 AND status = 'open' AND side = 'bid' AND book_price >= $3
		 ORDER BY book_price DESC, seq ASC LIMIT $4)`,
		market, maxBid, minAsk, MaxCrossingOrders*len(reqs))
	if err != nil {
		return err
	}
	makers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	_, err = lockAccounts(ctx, tx, append(ids, makers...))
	return err
}
