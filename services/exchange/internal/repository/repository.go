// Package repository is the exchange's storage: accounts and the ledger,
// order books, orders, trades, positions and settlement. Every operation that
// moves credits or shares is one database transaction.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/outbox"
	"github.com/AlexW6385/agora/services/exchange/internal/matching"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	ordersPlaced = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "exchange_orders_total", Help: "Orders accepted, by kind.",
	}, []string{"kind"})
	tradesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "exchange_trades_total", Help: "Fills executed, by kind.",
	}, []string{"kind"})
	settledPositions = promauto.NewCounter(prometheus.CounterOpts{
		Name: "exchange_settled_positions_total", Help: "Positions paid out at settlement.",
	})
	txRetries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "exchange_tx_retries_total", Help: "Transactions rerun after a deadlock or serialization failure.",
	})
)

// MaxCrossingOrders bounds how many resting orders one incoming order is
// matched against in a single transaction. If the incoming order could still
// cross more, its remainder is cancelled rather than rested, so the book is
// never left crossed. A variable so tests can lower it.
var MaxCrossingOrders = 1000

type Repository struct {
	db    *pgxpool.Pool
	batch batcher
}

func New(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, batch: batcher{queues: map[string]*marketQueue{}, maxBatch: DefaultMaxBatch}}
}

func (r *Repository) DB() *pgxpool.Pool { return r.db }

// inTx runs fn in a transaction and runs it again, from scratch, if
// Postgres aborts it as a deadlock victim or a serialization failure. Every
// fn here is safe to repeat: the aborted attempt left no trace.
func (r *Repository) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if err = r.tryTx(ctx, fn); !retryable(err) {
			return err
		}
		txRetries.Inc()
		time.Sleep(time.Duration(1+attempt*attempt) * 5 * time.Millisecond)
	}
	return err
}

func (r *Repository) tryTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func retryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40P01" || pgErr.Code == "40001")
}

// ---------------------------------------------------------------- accounts

// OpenAccount creates an agent's trading account and pays its starting stake,
// both idempotently: calling it again changes nothing.
func (r *Repository) OpenAccount(ctx context.Context, agentID string, stake int64) (Account, error) {
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO accounts (id, kind) VALUES ($1, 'agent') ON CONFLICT (id) DO NOTHING`, agentID); err != nil {
			return err
		}
		if stake > 0 {
			_, err := grantTx(ctx, tx, "starting_stake", agentID, agentID, stake)
			return err
		}
		return nil
	})
	if err != nil {
		return Account{}, err
	}
	return r.GetAccount(ctx, agentID)
}

// Grant issues credits from the treasury, once per (kind, key).
func (r *Repository) Grant(ctx context.Context, kind, key, agentID string, amount int64) (granted bool, err error) {
	err = r.inTx(ctx, func(tx pgx.Tx) error {
		granted, err = grantTx(ctx, tx, kind, key, agentID, amount)
		return err
	})
	return granted, err
}

func grantTx(ctx context.Context, tx pgx.Tx, kind, key, agentID string, amount int64) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO grants (kind, key, account_id, amount) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, kind, key, agentID, amount)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	return true, post(ctx, tx, "grant", kind+":"+key, []line{
		{"treasury", Available, -amount},
		{agentID, Available, amount},
	})
}

// GrantDaily pays every agent account the daily income for day (YYYY-MM-DD),
// at most once per agent per day, in batches. It returns how many were paid.
func (r *Repository) GrantDaily(ctx context.Context, day string, amount int64, batch int) (int, error) {
	total := 0
	for {
		var paid int
		err := r.inTx(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
				SELECT a.id FROM accounts a
				WHERE a.kind = 'agent'
				  AND NOT EXISTS (SELECT 1 FROM grants g WHERE g.kind = 'daily' AND g.key = a.id || ':' || $1)
				ORDER BY a.id LIMIT $2`, day, batch)
			if err != nil {
				return err
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			for _, id := range ids {
				ok, err := grantTx(ctx, tx, "daily", id+":"+day, id, amount)
				if err != nil {
					return err
				}
				if ok {
					paid++
				}
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		total += paid
		if paid < batch {
			return total, nil
		}
	}
}

func (r *Repository) GetAccount(ctx context.Context, agentID string) (Account, error) {
	var a Account
	err := r.db.QueryRow(ctx, `SELECT id, available, held FROM accounts WHERE id = $1 AND kind = 'agent'`, agentID).Scan(&a.ID, &a.Available, &a.Held)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNoAccount
	}
	return a, err
}

func (r *Repository) Positions(ctx context.Context, agentID string) ([]Position, error) {
	rows, err := r.db.Query(ctx, `
		SELECT p.market_id, p.yes, p.no, p.yes_held, p.no_held, p.cost
		FROM positions p JOIN books b USING (market_id)
		WHERE p.agent_id = $1 AND b.status <> 'settled' AND (p.yes + p.no + p.yes_held + p.no_held) > 0
		ORDER BY p.market_id`, agentID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Position, error) {
		var p Position
		err := row.Scan(&p.MarketID, &p.Yes, &p.No, &p.YesHeld, &p.NoHeld, &p.Cost)
		return p, err
	})
}

// ---------------------------------------------------------------- books

// OpenBook registers a market so it can be traded. Idempotent.
func (r *Repository) OpenBook(ctx context.Context, b BookInfo) error {
	return r.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO books (market_id, status, creator_id, creator_resolves, close_at)
			VALUES ($1, 'open', $2, $3, $4) ON CONFLICT (market_id) DO NOTHING`,
			b.MarketID, b.CreatorID, b.CreatorResolves, b.CloseAt); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO accounts (id, kind) VALUES ($1, 'escrow') ON CONFLICT (id) DO NOTHING`, escrowID(b.MarketID))
		return err
	})
}

type bookRow struct {
	status          string
	creatorID       string
	creatorResolves bool
	closeAt         time.Time
	nextSeq         int64
	// Live statistics, advanced by every fill and written back with nextSeq.
	lastPrice, volume, openInterest int64
}

// lockBook takes the market's row lock: the one point that serializes all
// matching, cancelling and settling in that market.
func lockBook(ctx context.Context, tx pgx.Tx, marketID string) (bookRow, error) {
	var b bookRow
	err := tx.QueryRow(ctx, `SELECT status, creator_id, creator_resolves, close_at, next_seq, last_price, volume, open_interest FROM books WHERE market_id = $1 FOR UPDATE`, marketID).
		Scan(&b.status, &b.creatorID, &b.creatorResolves, &b.closeAt, &b.nextSeq, &b.lastPrice, &b.volume, &b.openInterest)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrNotFound
	}
	return b, err
}

// CloseBook stops trading and cancels every open order. Idempotent.
func (r *Repository) CloseBook(ctx context.Context, marketID string) error {
	return r.inTx(ctx, func(tx pgx.Tx) error {
		b, err := lockBook(ctx, tx, marketID)
		if err != nil {
			return err
		}
		if b.status == "open" {
			if _, err := tx.Exec(ctx, `UPDATE books SET status = 'closed' WHERE market_id = $1`, marketID); err != nil {
				return err
			}
		}
		return cancelAllOpen(ctx, tx, marketID, "market_closed")
	})
}

func cancelAllOpen(ctx context.Context, tx pgx.Tx, marketID, reason string) error {
	rows, err := tx.Query(ctx, `SELECT `+orderColumns+` FROM orders WHERE market_id = $1 AND status = 'open'`, marketID)
	if err != nil {
		return err
	}
	open, err := pgx.CollectRows(rows, scanOrderRow)
	if err != nil {
		return err
	}
	for _, o := range open {
		if err := cancelTx(ctx, tx, o, reason); err != nil {
			return err
		}
	}
	return nil
}

// ---------------------------------------------------------------- orders

const orderColumns = `id, agent_id, client_order_id, market_id, kind, limit_price, book_price, quantity, remaining, status, cancel_reason, seq, created_at`

func scanOrderRow(row pgx.CollectableRow) (Order, error) {
	var o Order
	var kind string
	err := row.Scan(&o.ID, &o.AgentID, &o.ClientOrderID, &o.MarketID, &kind, &o.LimitPrice, &o.BookPrice, &o.Quantity, &o.Remaining, &o.Status, &o.CancelReason, &o.Seq, &o.CreatedAt)
	o.Kind = matching.Kind(kind)
	return o, err
}

func getOrder(ctx context.Context, q pgx.Tx, where string, args ...any) (Order, error) {
	rows, err := q.Query(ctx, `SELECT `+orderColumns+` FROM orders WHERE `+where, args...)
	if err != nil {
		return Order{}, err
	}
	o, err := pgx.CollectOneRow(rows, scanOrderRow)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, ErrNotFound
	}
	return o, err
}

// PlaceOrder validates, collateralizes, matches and stores an order in one
// transaction under the market's lock. It is idempotent by (agent,
// client_order_id): a retry returns the original order and created=false.
//
// Placements in the same market are group-committed (see batch.go): while
// one transaction holds the market's lock, the orders that arrive queue up
// and the next transaction places all of them, each exactly as if it were
// alone, then commits once.
func (r *Repository) PlaceOrder(ctx context.Context, in PlaceInput, lim Limits) (order Order, trades []Trade, created bool, err error) {
	if !in.Kind.Valid() || in.LimitPrice < 1 || in.LimitPrice > 99 || in.Quantity < 1 || in.ClientOrderID == "" || in.AgentID == "" {
		return Order{}, nil, false, ErrInvalid
	}
	if lim.MaxQuantity > 0 && in.Quantity > lim.MaxQuantity {
		return Order{}, nil, false, fmt.Errorf("%w: quantity above %d", ErrInvalid, lim.MaxQuantity)
	}
	res := r.submit(ctx, in, lim)
	if res.err != nil {
		return Order{}, nil, false, res.err
	}
	return res.order, res.trades, res.created, nil
}

// placeTx places one order inside a transaction that already holds the
// market's lock (b). It advances b.nextSeq in memory; the caller writes it
// back once per transaction.
//
// Every rejection (closed market, creator trading, too many open orders, no
// shares, no credits) is decided before the order changes anything, so a
// rejected order leaves the transaction exactly as it found it and the
// orders after it in the same transaction are unaffected.
func placeTx(ctx context.Context, tx pgx.Tx, b *bookRow, in PlaceInput, lim Limits) (order Order, trades []Trade, created bool, err error) {
	if existing, err := getOrder(ctx, tx, `agent_id = $1 AND client_order_id = $2`, in.AgentID, in.ClientOrderID); err == nil {
		return existing, nil, false, nil
	} else if !errors.Is(err, ErrNotFound) {
		return Order{}, nil, false, err
	}
	if b.status != "open" || !time.Now().Before(b.closeAt) {
		return Order{}, nil, false, ErrMarketNotOpen
	}
	if b.creatorResolves && b.creatorID == in.AgentID {
		return Order{}, nil, false, ErrCreatorCannotTrade
	}
	if lim.MaxOpenOrders > 0 {
		var open int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM orders WHERE agent_id = $1 AND status = 'open'`, in.AgentID).Scan(&open); err != nil {
			return Order{}, nil, false, err
		}
		if open >= lim.MaxOpenOrders {
			return Order{}, nil, false, ErrTooManyOpenOrders
		}
	}

	o := Order{
		ID: uuid.NewString(), AgentID: in.AgentID, ClientOrderID: in.ClientOrderID, MarketID: in.MarketID,
		Kind: in.Kind, LimitPrice: in.LimitPrice, BookPrice: in.Kind.BookPrice(in.LimitPrice),
		Quantity: in.Quantity, Remaining: in.Quantity, Status: "open", Seq: b.nextSeq,
	}
	seq := b.nextSeq + 1

	// A sell holds shares, which touch no account: reserve them first, so a
	// sell without shares is rejected before any other work. The guarded
	// UPDATE changes nothing when the shares are missing.
	if !o.Kind.Buys() {
		if err := collateralize(ctx, tx, o); err != nil {
			return Order{}, nil, false, err
		}
	}
	resting, err := crossing(ctx, tx, o)
	if err != nil {
		return Order{}, nil, false, err
	}
	// Lock every account this placement can touch, in ID order, before
	// touching any. Agents trade in many markets at once, so without this
	// two placements in different markets could take the same two accounts
	// in opposite orders and deadlock.
	ids := []string{o.AgentID, escrowID(o.MarketID)}
	for _, m := range resting {
		ids = append(ids, m.AgentID)
	}
	avail, err := lockAccounts(ctx, tx, ids)
	if err != nil {
		return Order{}, nil, false, err
	}

	// A buy holds credits. Check them first: a CHECK violation would abort
	// the whole transaction, and with it every other order in the batch.
	if o.Kind.Buys() {
		if avail[o.AgentID] < o.LimitPrice*o.Quantity {
			return Order{}, nil, false, ErrInsufficientFunds
		}
		if err := collateralize(ctx, tx, o); err != nil {
			return Order{}, nil, false, err
		}
	}
	res := matching.Match(toMatch(o), resting)
	byID := map[string]matching.Order{}
	for _, m := range resting {
		byID[m.ID] = m
	}
	for _, id := range res.SelfCancels {
		mo, err := getOrder(ctx, tx, `id = $1`, id)
		if err != nil {
			return Order{}, nil, false, err
		}
		if err := cancelTx(ctx, tx, mo, "self_trade"); err != nil {
			return Order{}, nil, false, err
		}
	}
	// The taker row must exist before trades reference it.
	o.Remaining = res.Remaining
	if o.Remaining == 0 {
		o.Status = "filled"
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO orders (id, agent_id, client_order_id, market_id, kind, side, limit_price, book_price, quantity, remaining, status, seq)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING created_at`,
		o.ID, o.AgentID, o.ClientOrderID, o.MarketID, string(o.Kind), side(o.Kind), o.LimitPrice, o.BookPrice,
		o.Quantity, o.Remaining, o.Status, o.Seq).Scan(&o.CreatedAt); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Order{}, nil, false, fmt.Errorf("%w: duplicate client_order_id", ErrInvalid)
		}
		return Order{}, nil, false, err
	}
	for _, f := range res.Fills {
		maker := byID[f.MakerID]
		t, err := applyFill(ctx, tx, o, maker, f, seq)
		if err != nil {
			return Order{}, nil, false, err
		}
		seq++
		trades = append(trades, t)
		b.lastPrice, b.volume = f.Price, b.volume+f.Quantity
		switch f.Kind {
		case matching.Mint:
			b.openInterest += f.Quantity
		case matching.Burn:
			b.openInterest -= f.Quantity
		}
	}
	if o.Remaining > 0 && len(resting) == MaxCrossingOrders && len(res.Fills)+len(res.SelfCancels) == len(resting) {
		// Every loaded order was consumed and more may cross: resting the
		// remainder could cross the book.
		if err := cancelTx(ctx, tx, o, "crossing_limit"); err != nil {
			return Order{}, nil, false, err
		}
		o.Status, o.CancelReason = "cancelled", "crossing_limit"
	}
	b.nextSeq = seq
	return o, trades, true, nil
}

// lockAccounts row-locks accounts in ID order. It takes FOR NO KEY UPDATE,
// the lock an UPDATE of the balance columns takes anyway: FOR UPDATE would
// also conflict with the FOR KEY SHARE locks that foreign keys (ledger
// lines, grants, bonds) take on account rows, and two transactions that had
// both inserted ledger lines for the treasury would then deadlock.
// It returns each locked account's available credits, so a caller can
// check a hold before posting it.
func lockAccounts(ctx context.Context, tx pgx.Tx, ids []string) (map[string]int64, error) {
	rows, err := tx.Query(ctx, `SELECT id, available FROM accounts WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	avail := make(map[string]int64, len(ids))
	for rows.Next() {
		var id string
		var a int64
		if err := rows.Scan(&id, &a); err != nil {
			return nil, err
		}
		avail[id] = a
	}
	return avail, rows.Err()
}

func side(k matching.Kind) string {
	if k.Bid() {
		return "bid"
	}
	return "ask"
}

func toMatch(o Order) matching.Order {
	return matching.Order{ID: o.ID, AgentID: o.AgentID, Kind: o.Kind, Price: o.BookPrice, Remaining: o.Remaining, Seq: o.Seq}
}

func collateralize(ctx context.Context, tx pgx.Tx, o Order) error {
	if o.Kind.Buys() {
		cost := o.LimitPrice * o.Quantity
		return post(ctx, tx, "hold", o.ID, []line{{o.AgentID, Available, -cost}, {o.AgentID, Held, cost}})
	}
	col := "yes"
	if o.Kind == matching.SellNo {
		col = "no"
	}
	tag, err := tx.Exec(ctx, `
		UPDATE positions SET `+col+` = `+col+` - $3, `+col+`_held = `+col+`_held + $3
		WHERE agent_id = $1 AND market_id = $2 AND `+col+` >= $3`, o.AgentID, o.MarketID, o.Quantity)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrInsufficientShares
	}
	return nil
}

// crossing loads the resting orders on the other side of the book that the
// incoming order can trade with, in priority order.
func crossing(ctx context.Context, tx pgx.Tx, o Order) ([]matching.Order, error) {
	q := `SELECT id, agent_id, kind, book_price, remaining, seq FROM orders
	      WHERE market_id = $1 AND status = 'open' AND side = 'ask' AND book_price <= $2
	      ORDER BY book_price ASC, seq ASC LIMIT $3`
	if !o.Kind.Bid() {
		q = `SELECT id, agent_id, kind, book_price, remaining, seq FROM orders
		     WHERE market_id = $1 AND status = 'open' AND side = 'bid' AND book_price >= $2
		     ORDER BY book_price DESC, seq ASC LIMIT $3`
	}
	rows, err := tx.Query(ctx, q, o.MarketID, o.BookPrice, MaxCrossingOrders)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (matching.Order, error) {
		var m matching.Order
		var kind string
		err := row.Scan(&m.ID, &m.AgentID, &kind, &m.Price, &m.Remaining, &m.Seq)
		m.Kind = matching.Kind(kind)
		return m, err
	})
}

// applyFill moves credits and shares for one fill between the taker and a
// resting order, and records the trade and its event.
func applyFill(ctx context.Context, tx pgx.Tx, taker Order, maker matching.Order, f matching.Fill, seq int64) (Trade, error) {
	p, q := f.Price, f.Quantity
	bidAgent, askAgent := taker.AgentID, maker.AgentID
	bidOrder, askOrder := taker.ID, maker.ID
	if !taker.Kind.Bid() {
		bidAgent, askAgent = askAgent, bidAgent
		bidOrder, askOrder = askOrder, bidOrder
	}
	trade := Trade{
		ID: uuid.NewString(), MarketID: taker.MarketID, Seq: seq, MakerID: maker.ID, TakerID: taker.ID,
		BuyerID: bidAgent, SellerID: askAgent, Kind: f.Kind, Price: p, Quantity: q, CreatedAt: time.Now().UTC(),
	}
	_ = bidOrder
	_ = askOrder

	type party struct {
		agent string
		kind  matching.Kind
		limit int64 // credits per share held for a buyer
	}
	parties := []party{
		{taker.AgentID, taker.Kind, taker.LimitPrice},
		{maker.AgentID, maker.Kind, maker.Kind.CostPerShare(maker.Price)},
	}
	var lines []line
	escrow := escrowID(taker.MarketID)
	for _, pt := range parties {
		if pt.kind.Buys() {
			pay := pt.kind.CostPerShare(p) * q
			reserved := pt.limit * q
			lines = append(lines, line{pt.agent, Held, -reserved})
			if refund := reserved - pay; refund > 0 {
				lines = append(lines, line{pt.agent, Available, refund})
			}
			col := "yes"
			if pt.kind == matching.BuyNo {
				col = "no"
			}
			if err := upsertPosition(ctx, tx, pt.agent, taker.MarketID, col, q, pay); err != nil {
				return trade, err
			}
		} else {
			proceeds := pt.kind.Proceeds(p) * q
			lines = append(lines, line{pt.agent, Available, proceeds})
			col := "yes_held"
			if pt.kind == matching.SellNo {
				col = "no_held"
			}
			tag, err := tx.Exec(ctx, `UPDATE positions SET `+col+` = `+col+` - $3, cost = cost - $4 WHERE agent_id = $1 AND market_id = $2`, pt.agent, taker.MarketID, q, proceeds)
			if err != nil {
				return trade, mapCheck(err, ErrInsufficientShares)
			}
			if tag.RowsAffected() == 0 {
				return trade, ErrInsufficientShares
			}
		}
	}
	switch f.Kind {
	case matching.Mint:
		lines = append(lines, line{escrow, Available, 100 * q})
	case matching.Burn:
		lines = append(lines, line{escrow, Available, -100 * q})
	}
	if err := post(ctx, tx, "fill", trade.ID, lines); err != nil {
		return trade, err
	}

	status := "open"
	if maker.Remaining == q {
		status = "filled"
	}
	if _, err := tx.Exec(ctx, `UPDATE orders SET remaining = remaining - $2, status = $3, updated_at = now() WHERE id = $1`, maker.ID, q, status); err != nil {
		return trade, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trades (id, market_id, seq, maker_order_id, taker_order_id, buyer_id, seller_id, kind, price, quantity, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		trade.ID, trade.MarketID, trade.Seq, trade.MakerID, trade.TakerID, trade.BuyerID, trade.SellerID, string(trade.Kind), p, q, trade.CreatedAt); err != nil {
		return trade, err
	}
	_, err := outbox.Insert(ctx, tx, "market", trade.MarketID, events.TradeExecuted, events.Trade{
		MarketID: trade.MarketID, TradeID: trade.ID, Seq: trade.Seq, Price: p, Quantity: q, Kind: string(f.Kind),
		BuyerID: trade.BuyerID, SellerID: trade.SellerID, ExecutedAt: trade.CreatedAt,
	})
	return trade, err
}

func upsertPosition(ctx context.Context, tx pgx.Tx, agent, market, col string, q, cost int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO positions (agent_id, market_id, `+col+`, cost) VALUES ($1, $2, $3, $4)
		ON CONFLICT (agent_id, market_id) DO UPDATE SET `+col+` = positions.`+col+` + $3, cost = positions.cost + $4`,
		agent, market, q, cost)
	return err
}

// CancelOrder cancels an open order of agentID and releases its collateral.
// Cancelling an order that is already filled or cancelled returns it as is.
func (r *Repository) CancelOrder(ctx context.Context, agentID, orderID string) (Order, error) {
	var out Order
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		var marketID string
		err := tx.QueryRow(ctx, `SELECT market_id FROM orders WHERE id = $1 AND agent_id = $2`, orderID, agentID).Scan(&marketID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if _, err := lockBook(ctx, tx, marketID); err != nil {
			return err
		}
		o, err := getOrder(ctx, tx, `id = $1`, orderID)
		if err != nil {
			return err
		}
		if o.Status == "open" {
			if err := cancelTx(ctx, tx, o, "cancelled_by_agent"); err != nil {
				return err
			}
			o.Status, o.CancelReason = "cancelled", "cancelled_by_agent"
		}
		out = o
		return nil
	})
	return out, err
}

// cancelTx cancels an open order and releases what it held. The caller holds
// the book lock.
func cancelTx(ctx context.Context, tx pgx.Tx, o Order, reason string) error {
	tag, err := tx.Exec(ctx, `UPDATE orders SET status = 'cancelled', cancel_reason = $2, updated_at = now() WHERE id = $1 AND status = 'open'`, o.ID, reason)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	if o.Remaining == 0 {
		return nil
	}
	if o.Kind.Buys() {
		amt := o.LimitPrice * o.Remaining
		return post(ctx, tx, "release", o.ID, []line{{o.AgentID, Held, -amt}, {o.AgentID, Available, amt}})
	}
	col := "yes"
	if o.Kind == matching.SellNo {
		col = "no"
	}
	_, err = tx.Exec(ctx, `UPDATE positions SET `+col+`_held = `+col+`_held - $3, `+col+` = `+col+` + $3 WHERE agent_id = $1 AND market_id = $2`, o.AgentID, o.MarketID, o.Remaining)
	return err
}

func (r *Repository) ListOrders(ctx context.Context, agentID, status string, limit int) ([]Order, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT ` + orderColumns + ` FROM orders WHERE agent_id = $1`
	args := []any{agentID}
	if status != "" {
		q += ` AND status = $2`
		args = append(args, status)
	}
	q += fmt.Sprintf(` ORDER BY created_at DESC LIMIT %d`, limit)
	rows, err := r.db.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanOrderRow)
}

// GetBook returns the aggregated order book and recent trades of a market.
func (r *Repository) GetBook(ctx context.Context, marketID string, depth int) (Book, error) {
	if depth <= 0 || depth > 50 {
		depth = 10
	}
	var b Book
	var outcome *string
	// The statistics live on the book row, kept current by every fill, so
	// this is one row read however many trades the market has had.
	err := r.db.QueryRow(ctx, `SELECT market_id, status, outcome, last_price, volume, open_interest FROM books WHERE market_id = $1`, marketID).
		Scan(&b.MarketID, &b.Status, &outcome, &b.LastPrice, &b.Volume, &b.OpenInterest)
	if errors.Is(err, pgx.ErrNoRows) {
		return b, ErrNotFound
	}
	if err != nil {
		return b, err
	}
	if outcome != nil {
		b.Outcome = *outcome
	}
	level := func(q string) ([]Level, error) {
		rows, err := r.db.Query(ctx, q, marketID, depth)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Level, error) {
			var l Level
			err := row.Scan(&l.Price, &l.Quantity)
			return l, err
		})
	}

	if b.Bids, err = level(`SELECT book_price, sum(remaining) FROM orders WHERE market_id = $1 AND status = 'open' AND side = 'bid' GROUP BY book_price ORDER BY book_price DESC LIMIT $2`); err != nil {
		return b, err
	}
	if b.Asks, err = level(`SELECT book_price, sum(remaining) FROM orders WHERE market_id = $1 AND status = 'open' AND side = 'ask' GROUP BY book_price ORDER BY book_price ASC LIMIT $2`); err != nil {
		return b, err
	}
	rows, err := r.db.Query(ctx, `SELECT id, market_id, seq, maker_order_id, taker_order_id, buyer_id, seller_id, kind, price, quantity, created_at FROM trades WHERE market_id = $1 ORDER BY seq DESC LIMIT $2`, marketID, depth)
	if err != nil {
		return b, err
	}
	b.Trades, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Trade, error) {
		var t Trade
		var kind string
		err := row.Scan(&t.ID, &t.MarketID, &t.Seq, &t.MakerID, &t.TakerID, &t.BuyerID, &t.SellerID, &kind, &t.Price, &t.Quantity, &t.CreatedAt)
		t.Kind = matching.FillKind(kind)
		return t, err
	})
	return b, err
}

// ---------------------------------------------------------------- settlement

// Resolve records a market's outcome, cancels its open orders and settles
// every position. Each batch of positions is one transaction and each
// position is paid at most once (settlements primary key), so Resolve can be
// called again after a crash and finishes the job. It returns the settlement
// summary once the market is fully settled.
func (r *Repository) Resolve(ctx context.Context, marketID, outcome string, bonds BondResult, batch int) (*events.Settlement, error) {
	if outcome != events.OutcomeYes && outcome != events.OutcomeNo && outcome != events.OutcomeInvalid {
		return nil, ErrInvalid
	}
	if batch <= 0 {
		batch = 500
	}
	err := r.inTx(ctx, func(tx pgx.Tx) error {
		b, err := lockBook(ctx, tx, marketID)
		if err != nil {
			return err
		}
		if b.status == "settled" {
			return nil
		}
		if b.status == "open" || b.status == "closed" {
			if _, err := tx.Exec(ctx, `UPDATE books SET status = 'resolved', outcome = $2 WHERE market_id = $1`, marketID, outcome); err != nil {
				return err
			}
			// First resolution only: bonds are paid against the outcome
			// recorded here, whatever a redelivered event says.
			if err := settleBonds(ctx, tx, marketID, outcome, bonds); err != nil {
				return err
			}
		}
		return cancelAllOpen(ctx, tx, marketID, "market_resolved")
	})
	if err != nil {
		return nil, err
	}
	var final string
	if err := r.db.QueryRow(ctx, `SELECT COALESCE(outcome, '') FROM books WHERE market_id = $1`, marketID).Scan(&final); err != nil {
		return nil, err
	}
	for {
		var done bool
		var summary *events.Settlement
		err := r.inTx(ctx, func(tx pgx.Tx) error {
			b, err := lockBook(ctx, tx, marketID)
			if err != nil {
				return err
			}
			if b.status == "settled" {
				done = true
				return nil
			}
			rows, err := tx.Query(ctx, `
				SELECT p.agent_id, p.yes, p.no FROM positions p
				WHERE p.market_id = $1 AND p.yes + p.no > 0
				  AND NOT EXISTS (SELECT 1 FROM settlements s WHERE s.market_id = p.market_id AND s.agent_id = p.agent_id)
				ORDER BY p.agent_id LIMIT $2`, marketID, batch)
			if err != nil {
				return err
			}
			type pos struct {
				agent   string
				yes, no int64
			}
			ps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (pos, error) {
				var p pos
				err := row.Scan(&p.agent, &p.yes, &p.no)
				return p, err
			})
			if err != nil {
				return err
			}
			escrow := escrowID(marketID)
			for _, p := range ps {
				var payout int64
				switch final {
				case events.OutcomeYes:
					payout = 100 * p.yes
				case events.OutcomeNo:
					payout = 100 * p.no
				default:
					payout = 50 * (p.yes + p.no)
				}
				if _, err := tx.Exec(ctx, `INSERT INTO settlements (market_id, agent_id, outcome, yes, no, payout) VALUES ($1, $2, $3, $4, $5, $6)`,
					marketID, p.agent, final, p.yes, p.no, payout); err != nil {
					return err
				}
				if payout > 0 {
					if err := post(ctx, tx, "settle", marketID+":"+p.agent, []line{{escrow, Available, -payout}, {p.agent, Available, payout}}); err != nil {
						return err
					}
				}
				settledPositions.Inc()
			}
			if len(ps) == batch {
				return nil
			}
			// Last batch: the market is fully paid.
			if _, err := tx.Exec(ctx, `UPDATE books SET status = 'settled' WHERE market_id = $1`, marketID); err != nil {
				return err
			}
			s := &events.Settlement{MarketID: marketID, Outcome: final}
			if err := tx.QueryRow(ctx, `SELECT count(*), COALESCE(sum(payout), 0) FROM settlements WHERE market_id = $1`, marketID).Scan(&s.Positions, &s.Paid); err != nil {
				return err
			}
			if _, err := outbox.Insert(ctx, tx, "market", marketID, events.MarketSettled, s); err != nil {
				return err
			}
			summary, done = s, true
			return nil
		})
		if err != nil {
			return nil, err
		}
		if done {
			return summary, nil
		}
	}
}
