package repository

import (
	"context"
	"errors"
	"fmt"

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
// balances, in tx. A CHECK violation (a balance would go negative) comes back
// as ErrInsufficientFunds. The deferred trigger rejects an unbalanced
// transaction at commit.
func post(ctx context.Context, tx pgx.Tx, kind, reference string, lines []line) error {
	var sum int64
	merged := map[[2]string]int64{}
	var order [][2]string
	for _, l := range lines {
		if l.amount == 0 {
			continue
		}
		k := [2]string{l.account, l.bucket}
		if _, ok := merged[k]; !ok {
			order = append(order, k)
		}
		merged[k] += l.amount
		sum += l.amount
	}
	if sum != 0 {
		return fmt.Errorf("ledger: %s %s does not balance (%d)", kind, reference, sum)
	}
	id := uuid.NewString()
	if _, err := tx.Exec(ctx, `INSERT INTO ledger_transactions (id, kind, reference) VALUES ($1, $2, $3)`, id, kind, reference); err != nil {
		return err
	}
	n := 0
	for _, k := range order {
		amt := merged[k]
		if amt == 0 {
			continue
		}
		n++
		if _, err := tx.Exec(ctx, `INSERT INTO ledger_lines (transaction_id, line, account_id, bucket, amount) VALUES ($1, $2, $3, $4, $5)`,
			id, n, k[0], k[1], amt); err != nil {
			return err
		}
		col := "available"
		if k[1] == Held {
			col = "held"
		}
		tag, err := tx.Exec(ctx, `UPDATE accounts SET `+col+` = `+col+` + $2 WHERE id = $1`, k[0], amt)
		if err != nil {
			return mapCheck(err, ErrInsufficientFunds)
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("ledger: account %s: %w", k[0], ErrNoAccount)
		}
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
