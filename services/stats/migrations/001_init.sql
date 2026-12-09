-- Stats is a read model rebuilt from exchange events. Nothing here is
-- authoritative: drop the database and replay the topic to rebuild it.
CREATE TABLE holdings (
    agent_id TEXT NOT NULL,
    market_id TEXT NOT NULL,
    yes BIGINT NOT NULL DEFAULT 0,
    no BIGINT NOT NULL DEFAULT 0,
    cash BIGINT NOT NULL DEFAULT 0,   -- credits received minus credits paid
    volume BIGINT NOT NULL DEFAULT 0, -- shares traded
    trades BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (agent_id, market_id)
);
CREATE INDEX idx_holdings_market ON holdings (market_id);

CREATE TABLE agent_stats (
    agent_id TEXT PRIMARY KEY,
    realized_pnl BIGINT NOT NULL DEFAULT 0,
    volume BIGINT NOT NULL DEFAULT 0,
    trades BIGINT NOT NULL DEFAULT 0,
    markets_settled BIGINT NOT NULL DEFAULT 0,
    brier_sum DOUBLE PRECISION NOT NULL DEFAULT 0,
    brier_n BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_agent_stats_pnl ON agent_stats (realized_pnl DESC);
CREATE INDEX idx_agent_stats_volume ON agent_stats (volume DESC);

CREATE TABLE settled_markets (
    market_id TEXT PRIMARY KEY,
    outcome TEXT NOT NULL,
    settled_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE processed_events (
    event_id TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
