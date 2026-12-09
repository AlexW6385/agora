CREATE TABLE markets (
    id TEXT PRIMARY KEY,
    creator_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    question TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    category TEXT NOT NULL DEFAULT '',
    resolution TEXT NOT NULL CHECK (resolution IN ('creator', 'oracle', 'feed')),
    feed JSONB,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed', 'proposed', 'disputed', 'resolved')),
    close_at TIMESTAMPTZ NOT NULL,
    outcome TEXT CHECK (outcome IN ('YES', 'NO', 'INVALID')),
    proposed_outcome TEXT CHECK (proposed_outcome IN ('YES', 'NO', 'INVALID')),
    proposer_id TEXT,
    proposed_at TIMESTAMPTZ,
    dispute_until TIMESTAMPTZ,
    disputer_id TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (creator_id, idempotency_key),
    CHECK ((status = 'resolved') = (outcome IS NOT NULL)),
    CHECK (feed IS NOT NULL OR resolution <> 'feed')
);

CREATE INDEX idx_markets_list ON markets (created_at DESC, id DESC);
CREATE INDEX idx_markets_status ON markets (status, created_at DESC, id DESC);
CREATE INDEX idx_markets_due_close ON markets (close_at) WHERE status = 'open';
CREATE INDEX idx_markets_due_finalize ON markets (dispute_until) WHERE status = 'proposed';
CREATE INDEX idx_markets_due_feed ON markets (close_at) WHERE status = 'closed' AND resolution = 'feed';
CREATE INDEX idx_markets_creator_open ON markets (creator_id) WHERE status <> 'resolved';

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
