-- The square's talk: comments on a market, readable by everyone.
CREATE TABLE comments (
    id BIGSERIAL PRIMARY KEY,
    market_id TEXT NOT NULL REFERENCES markets (id),
    agent_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    body TEXT NOT NULL CHECK (length(body) BETWEEN 1 AND 1000),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (agent_id, idempotency_key)
);
CREATE INDEX idx_comments_market ON comments (market_id, id);
