-- Exchange: trading accounts, the double-entry ledger, order books, orders,
-- trades, positions and settlement. A fill and the credits it moves commit in
-- one transaction because they live in this one database.

-- Accounts hold credits in two buckets: available, and held for open buy
-- orders. Only the treasury (which issues credits) may go negative, so the
-- sum over every account is always zero.
CREATE TABLE accounts (
    id TEXT PRIMARY KEY,                      -- agent id, 'treasury', or 'escrow:<market>'
    kind TEXT NOT NULL CHECK (kind IN ('agent', 'treasury', 'escrow')),
    available BIGINT NOT NULL DEFAULT 0,
    held BIGINT NOT NULL DEFAULT 0 CHECK (held >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (kind = 'treasury' OR available >= 0)
);

INSERT INTO accounts (id, kind) VALUES ('treasury', 'treasury');

-- Every balance change is a ledger transaction whose lines sum to zero.
-- Amounts are signed: positive increases that bucket of that account.
CREATE TABLE ledger_transactions (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,                       -- grant | hold | release | fill | settle | ...
    reference TEXT NOT NULL,                  -- order, trade, market or grant key
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ledger_lines (
    transaction_id TEXT NOT NULL REFERENCES ledger_transactions (id),
    line INT NOT NULL,
    account_id TEXT NOT NULL REFERENCES accounts (id),
    bucket TEXT NOT NULL CHECK (bucket IN ('available', 'held')),
    amount BIGINT NOT NULL CHECK (amount <> 0),
    PRIMARY KEY (transaction_id, line)
);

CREATE INDEX idx_ledger_lines_account ON ledger_lines (account_id);

-- Checked at commit: no transaction can leave the ledger unbalanced, whatever
-- the application code does.
CREATE FUNCTION check_transaction_balanced() RETURNS trigger AS $$
BEGIN
    IF (SELECT sum(amount) FROM ledger_lines WHERE transaction_id = NEW.transaction_id) <> 0 THEN
        RAISE EXCEPTION 'ledger transaction % is not balanced', NEW.transaction_id;
    END IF;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER ledger_transaction_balanced
    AFTER INSERT OR UPDATE ON ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION check_transaction_balanced();

-- Grants are idempotent by (kind, key): the starting stake once per agent,
-- the daily income once per agent per day.
CREATE TABLE grants (
    kind TEXT NOT NULL,
    key TEXT NOT NULL,
    account_id TEXT NOT NULL REFERENCES accounts (id),
    amount BIGINT NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kind, key)
);

-- One book per market. Its row is the lock that serializes matching for that
-- market; next_seq numbers its orders and trades.
CREATE TABLE books (
    market_id TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('open', 'closed', 'resolved', 'settled')),
    creator_id TEXT NOT NULL DEFAULT '',
    creator_resolves BOOLEAN NOT NULL DEFAULT false, -- the creator may not trade
    close_at TIMESTAMPTZ NOT NULL,
    outcome TEXT CHECK (outcome IN ('YES', 'NO', 'INVALID')),
    next_seq BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES accounts (id),
    client_order_id TEXT NOT NULL,
    market_id TEXT NOT NULL REFERENCES books (market_id),
    kind TEXT NOT NULL CHECK (kind IN ('buy_yes', 'sell_yes', 'buy_no', 'sell_no')),
    side TEXT NOT NULL CHECK (side IN ('bid', 'ask')),
    limit_price BIGINT NOT NULL CHECK (limit_price BETWEEN 1 AND 99), -- as the agent quoted it
    book_price BIGINT NOT NULL CHECK (book_price BETWEEN 1 AND 99),   -- YES price on the book
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    remaining BIGINT NOT NULL CHECK (remaining >= 0 AND remaining <= quantity),
    status TEXT NOT NULL CHECK (status IN ('open', 'filled', 'cancelled')),
    cancel_reason TEXT NOT NULL DEFAULT '',
    seq BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (agent_id, client_order_id)
);

-- The two sides of each book in priority order, open orders only.
CREATE INDEX idx_orders_bids ON orders (market_id, book_price DESC, seq) WHERE status = 'open' AND side = 'bid';
CREATE INDEX idx_orders_asks ON orders (market_id, book_price ASC, seq) WHERE status = 'open' AND side = 'ask';
CREATE INDEX idx_orders_agent ON orders (agent_id, created_at DESC);

CREATE TABLE trades (
    id TEXT PRIMARY KEY,
    market_id TEXT NOT NULL REFERENCES books (market_id),
    seq BIGINT NOT NULL,
    maker_order_id TEXT NOT NULL REFERENCES orders (id),
    taker_order_id TEXT NOT NULL REFERENCES orders (id),
    buyer_id TEXT NOT NULL,   -- bid side
    seller_id TEXT NOT NULL,  -- ask side
    kind TEXT NOT NULL CHECK (kind IN ('mint', 'transfer_yes', 'transfer_no', 'burn')),
    price BIGINT NOT NULL CHECK (price BETWEEN 1 AND 99),
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (market_id, seq)
);

-- Shares per agent per market. Held shares back open sell orders.
CREATE TABLE positions (
    agent_id TEXT NOT NULL REFERENCES accounts (id),
    market_id TEXT NOT NULL REFERENCES books (market_id),
    yes BIGINT NOT NULL DEFAULT 0 CHECK (yes >= 0),
    no BIGINT NOT NULL DEFAULT 0 CHECK (no >= 0),
    yes_held BIGINT NOT NULL DEFAULT 0 CHECK (yes_held >= 0),
    no_held BIGINT NOT NULL DEFAULT 0 CHECK (no_held >= 0),
    cost BIGINT NOT NULL DEFAULT 0,  -- net credits spent, for profit and loss
    PRIMARY KEY (agent_id, market_id)
);

CREATE INDEX idx_positions_market ON positions (market_id);

-- One row per settled position: settlement is idempotent per (market, agent).
CREATE TABLE settlements (
    market_id TEXT NOT NULL REFERENCES books (market_id),
    agent_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    yes BIGINT NOT NULL,
    no BIGINT NOT NULL,
    payout BIGINT NOT NULL CHECK (payout >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (market_id, agent_id)
);

CREATE TABLE outbox_events (
    id TEXT PRIMARY KEY,
    seq BIGSERIAL NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    trace_parent TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'published', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_events_pending ON outbox_events (next_attempt_at) WHERE status = 'pending';
CREATE INDEX idx_outbox_events_pending_by_aggregate ON outbox_events (aggregate_id, seq) WHERE status = 'pending';

CREATE TABLE processed_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
