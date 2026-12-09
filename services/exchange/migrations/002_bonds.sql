-- Bonds back oracle proposals and disputes. They sit in the agent's held
-- bucket until the market resolves; then they are returned, or paid to the
-- side that was right.
CREATE TABLE bonds (
    market_id TEXT NOT NULL REFERENCES books (market_id),
    agent_id TEXT NOT NULL REFERENCES accounts (id),
    role TEXT NOT NULL CHECK (role IN ('proposer', 'disputer')),
    amount BIGINT NOT NULL CHECK (amount > 0),
    status TEXT NOT NULL DEFAULT 'held' CHECK (status IN ('held', 'returned', 'forfeited')),
    paid_to TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (market_id, agent_id, role)
);
