package repository

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Bucket of an account.
const (
	Available = "available"
	Held      = "held"
)

// line is one signed movement in a ledger transaction: positive increases
// that bucket of that account.
type line struct {
	account string
	bucket  string
	amount  int64
}

// post records a balanced ledger transaction and applies it to account
// balances, in tx, in three statements however many lines it has. Accounts
// are locked in ID order, so two transactions touching the same accounts
// cannot deadlock inside post. A CHECK violation (a balance would go
// negative) comes back as ErrInsufficientFunds; the deferred trigger rejects
// an unbalanced transaction at commit.
func post(ctx context.Context, tx pgx.Tx, kind, reference string, lines []line) error {
	var sum int64
	merged := map[[2]string]int64{}
	for _, l := range lines {
		if l.amount == 0 {
			continue
		}
		merged[[2]string{l.account, l.bucket}] += l.amount
		sum += l.amount
	}
	if sum != 0 {
		return fmt.Errorf("ledger: %s %s does not balance (%d)", kind, reference, sum)
	}
	keys := make([][2]string, 0, len(merged))
	for k, v := range merged {
		if v != 0 {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][0] != keys[j][0] {
			return keys[i][0] < keys[j][0]
		}
		return keys[i][1] < keys[j][1]
	})
	accts, buckets, amounts := make([]string, len(keys)), make([]string, len(keys)), make([]int64, len(keys))
	deltaAv, deltaHe := map[string]int64{}, map[string]int64{}
	var ids []string
	for i, k := range keys {
		accts[i], buckets[i], amounts[i] = k[0], k[1], merged[k]
		if _, seen := deltaAv[k[0]]; !seen {
			if _, seen2 := deltaHe[k[0]]; !seen2 {
				ids = append(ids, k[0])
			}
		}
		if k[1] == Held {
			deltaHe[k[0]] += merged[k]
		} else {
			deltaAv[k[0]] += merged[k]
		}
	}
	av, he := make([]int64, len(ids)), make([]int64, len(ids))
	for i, id := range ids {
		av[i], he[i] = deltaAv[id], deltaHe[id]
	}

	if _, err := tx.Exec(ctx, `
		WITH t AS (INSERT INTO ledger_transactions (id, kind, reference) VALUES ($1, $2, $3) RETURNING id)
		INSERT INTO ledger_lines (transaction_id, line, account_id, bucket, amount)
		SELECT t.id, l.n, l.account, l.bucket, l.amount
		FROM t, unnest($4::text[], $5::text[], $6::bigint[]) WITH ORDINALITY AS l(account, bucket, amount, n)`,
		uuid.NewString(), kind, reference, accts, buckets, amounts); err != nil {
		return err
	}
	// Lock first, in ID order, in its own statement: an UPDATE ... FROM
	// takes row locks in whatever order its plan visits the rows.
	if _, err := lockAccounts(ctx, tx, ids); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE accounts a SET available = a.available + d.av, held = a.held + d.he
		FROM unnest($1::text[], $2::bigint[], $3::bigint[]) AS d(id, av, he)
		WHERE a.id = d.id`, ids, av, he)
	if err != nil {
		return mapCheck(err, ErrInsufficientFunds)
	}
	if int(tag.RowsAffected()) != len(ids) {
		return fmt.Errorf("ledger: %s %s: %w", kind, reference, ErrNoAccount)
	}
	return nil
}

// mapCheck turns a CHECK constraint violation into sentinel.
func mapCheck(err error, sentinel error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23514" {
		return sentinel
	}
	return err
}

func escrowID(marketID string) string { return "escrow:" + marketID }

var txRepeatableRead = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
