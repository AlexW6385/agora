package repository

import (
	"context"
	"fmt"
)

// Violation is a broken money or share invariant found by CheckInvariants.
type Violation struct {
	Rule   string
	Detail string
}

func (v Violation) String() string { return v.Rule + ": " + v.Detail }

// CheckInvariants verifies the exchange's books from first principles. It
// reads in one REPEATABLE READ snapshot so concurrent trading cannot produce
// false alarms. The reconciler runs it on a schedule; tests run it after
// every scenario.
func (r *Repository) CheckInvariants(ctx context.Context) ([]Violation, error) {
	tx, err := r.db.BeginTx(ctx, txRepeatableRead)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var out []Violation
	check := func(rule, q string) error {
		rows, err := tx.Query(ctx, q)
		if err != nil {
			return fmt.Errorf("%s: %w", rule, err)
		}
		defer rows.Close()
		for rows.Next() {
			var d string
			if err := rows.Scan(&d); err != nil {
				return err
			}
			out = append(out, Violation{rule, d})
		}
		return rows.Err()
	}
	rules := []struct{ rule, q string }{
		// 1. No credits are created or destroyed outside the treasury.
		{"conservation", `
			SELECT 'sum of all balances = ' || s FROM (SELECT sum(available + held) s FROM accounts) x WHERE s <> 0`},
		// 2. Every balance equals the sum of its ledger lines.
		{"ledger_matches_balance", `
			SELECT a.id || ' ' || a.available || '/' || a.held || ' vs ledger ' || COALESCE(l.av, 0) || '/' || COALESCE(l.he, 0)
			FROM accounts a LEFT JOIN (
				SELECT account_id,
				       sum(amount) FILTER (WHERE bucket = 'available') av,
				       sum(amount) FILTER (WHERE bucket = 'held') he
				FROM ledger_lines GROUP BY account_id) l ON l.account_id = a.id
			WHERE a.available <> COALESCE(l.av, 0) OR a.held <> COALESCE(l.he, 0)`},
		// 3. Held credits are exactly what open buy orders and bonds reserve.
		{"held_matches_orders", `
			SELECT a.id || ' held ' || a.held || ' vs open buys ' || COALESCE(o.r, 0) || ' + bonds ' || COALESCE(b.r, 0)
			FROM accounts a
			LEFT JOIN (
				SELECT agent_id, sum(limit_price * remaining) r FROM orders
				WHERE status = 'open' AND kind IN ('buy_yes', 'buy_no') GROUP BY agent_id) o ON o.agent_id = a.id
			LEFT JOIN (SELECT agent_id, sum(amount) r FROM bonds WHERE status = 'held' GROUP BY agent_id) b ON b.agent_id = a.id
			WHERE a.kind = 'agent' AND a.held <> COALESCE(o.r, 0) + COALESCE(b.r, 0)`},
		// 4. Held shares are exactly what open sell orders reserve.
		{"shares_held_match_orders", `
			SELECT p.agent_id || ' ' || p.market_id || ' held ' || p.yes_held || '/' || p.no_held || ' vs open sells ' || COALESCE(o.y, 0) || '/' || COALESCE(o.n, 0)
			FROM positions p LEFT JOIN (
				SELECT agent_id, market_id,
				       sum(remaining) FILTER (WHERE kind = 'sell_yes') y,
				       sum(remaining) FILTER (WHERE kind = 'sell_no') n
				FROM orders WHERE status = 'open' GROUP BY agent_id, market_id) o USING (agent_id, market_id)
			WHERE p.yes_held <> COALESCE(o.y, 0) OR p.no_held <> COALESCE(o.n, 0)`},
		// 5. YES and NO shares exist in equal numbers, and escrow holds 100
		//    credits for each outstanding pair until the market settles.
		{"escrow_backs_sets", `
			SELECT b.market_id || ' yes ' || COALESCE(s.y, 0) || ' no ' || COALESCE(s.n, 0) || ' escrow ' || COALESCE(e.available, 0)
			FROM books b
			LEFT JOIN (SELECT market_id, sum(yes + yes_held) y, sum(no + no_held) n FROM positions GROUP BY market_id) s USING (market_id)
			LEFT JOIN accounts e ON e.id = 'escrow:' || b.market_id
			WHERE b.status IN ('open', 'closed')
			  AND (COALESCE(s.y, 0) <> COALESCE(s.n, 0) OR COALESCE(e.available, 0) <> 100 * COALESCE(s.y, 0))`},
		// 6. A settled market's escrow is empty.
		{"settled_escrow_empty", `
			SELECT b.market_id || ' escrow ' || e.available || '/' || e.held
			FROM books b JOIN accounts e ON e.id = 'escrow:' || b.market_id
			WHERE b.status = 'settled' AND (e.available <> 0 OR e.held <> 0)`},
		// 7. Every trade's quantity is accounted for by its orders.
		{"orders_match_trades", `
			SELECT o.id || ' filled ' || (o.quantity - o.remaining) || ' vs trades ' || COALESCE(t.q, 0)
			FROM orders o LEFT JOIN (
				SELECT id, sum(q) q FROM (
					SELECT maker_order_id id, quantity q FROM trades
					UNION ALL SELECT taker_order_id, quantity FROM trades) x GROUP BY id) t ON t.id = o.id
			WHERE o.quantity - o.remaining <> COALESCE(t.q, 0)`},
		// Not a money rule but checked with them: each book's live statistics,
		// kept by every fill, agree with its trades and positions.
		{"book_stats_match_trades", `
			SELECT b.market_id || ' last/volume/open ' || b.last_price || '/' || b.volume || '/' || b.open_interest
			       || ' vs ' || COALESCE(l.price, 0) || '/' || COALESCE(v.q, 0) || '/' || COALESCE(s.y, 0)
			FROM books b
			LEFT JOIN LATERAL (SELECT price FROM trades t WHERE t.market_id = b.market_id ORDER BY seq DESC LIMIT 1) l ON true
			LEFT JOIN (SELECT market_id, sum(quantity) q FROM trades GROUP BY market_id) v USING (market_id)
			LEFT JOIN (SELECT market_id, sum(yes + yes_held) y FROM positions GROUP BY market_id) s USING (market_id)
			WHERE b.last_price <> COALESCE(l.price, 0) OR b.volume <> COALESCE(v.q, 0) OR b.open_interest <> COALESCE(s.y, 0)`},
	}
	for _, c := range rules {
		if err := check(c.rule, c.q); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// BookStatuses returns the exchange-side status of each market ID; IDs with
// no book are absent.
func (r *Repository) BookStatuses(ctx context.Context, ids []string) (map[string]string, error) {
	rows, err := r.db.Query(ctx, `SELECT market_id, status FROM books WHERE market_id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, st string
		if err := rows.Scan(&id, &st); err != nil {
			return nil, err
		}
		out[id] = st
	}
	return out, rows.Err()
}
