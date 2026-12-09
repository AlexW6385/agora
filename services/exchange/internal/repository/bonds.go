package repository

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Bond roles.
const (
	Proposer = "proposer"
	Disputer = "disputer"
)

// PostBond holds amount of agentID's credits against a proposal or dispute
// in a market. It is idempotent by (market, agent, role): a retry after a lost
// reply holds nothing more.
func (r *Repository) PostBond(ctx context.Context, marketID, agentID, role string, amount int64) error {
	if (role != Proposer && role != Disputer) || amount <= 0 {
		return ErrInvalid
	}
	return r.inTx(ctx, func(tx pgx.Tx) error {
		b, err := lockBook(ctx, tx, marketID)
		if err != nil {
			return err
		}
		if b.status != "open" && b.status != "closed" {
			return ErrMarketNotOpen
		}
		tag, err := tx.Exec(ctx, `INSERT INTO bonds (market_id, agent_id, role, amount) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, marketID, agentID, role, amount)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		err = post(ctx, tx, "bond", marketID+":"+agentID+":"+role, []line{{agentID, Available, -amount}, {agentID, Held, amount}})
		if errors.Is(err, ErrNoAccount) {
			return ErrNoAccount
		}
		return err
	})
}

// BondResult says how a market's oracle process ended, so bonds can be paid.
type BondResult struct {
	ProposerID string
	Proposed   string
	DisputerID string
}

// settleBonds returns or awards every held bond of a market. The proposer
// gets its bond back unless it was disputed and the final outcome differs
// from its proposal; then the disputer gets both. A disputer that was wrong
// loses its bond to the proposer. Bonds that are not the recorded proposer's
// or disputer's (a retry that lost a race) are returned.
func settleBonds(ctx context.Context, tx pgx.Tx, marketID, final string, br BondResult) error {
	rows, err := tx.Query(ctx, `SELECT agent_id, role, amount FROM bonds WHERE market_id = $1 AND status = 'held' ORDER BY agent_id, role`, marketID)
	if err != nil {
		return err
	}
	type bond struct {
		agent, role string
		amount      int64
	}
	bonds, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (bond, error) {
		var b bond
		err := row.Scan(&b.agent, &b.role, &b.amount)
		return b, err
	})
	if err != nil {
		return err
	}
	hasDisputer := false
	for _, b := range bonds {
		if b.role == Disputer && b.agent == br.DisputerID {
			hasDisputer = true
		}
	}
	proposerRight := final == br.Proposed
	for _, b := range bonds {
		to := b.agent
		switch {
		case b.role == Proposer && b.agent == br.ProposerID && hasDisputer && !proposerRight:
			to = br.DisputerID
		case b.role == Disputer && b.agent == br.DisputerID && proposerRight && br.ProposerID != "":
			to = br.ProposerID
		}
		status := "returned"
		if to != b.agent {
			status = "forfeited"
		}
		if _, err := tx.Exec(ctx, `UPDATE bonds SET status = $4, paid_to = $5 WHERE market_id = $1 AND agent_id = $2 AND role = $3`, marketID, b.agent, b.role, status, to); err != nil {
			return err
		}
		if err := post(ctx, tx, "bond_"+status, marketID+":"+b.agent+":"+b.role, []line{{b.agent, Held, -b.amount}, {to, Available, b.amount}}); err != nil {
			return err
		}
	}
	return nil
}
