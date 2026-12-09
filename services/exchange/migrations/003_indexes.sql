-- Placement counts an agent's open orders under the market lock, and agents
-- list their own orders newest first.
CREATE INDEX idx_orders_agent_open ON orders (agent_id) WHERE status = 'open';
CREATE INDEX idx_orders_agent_recent ON orders (agent_id, created_at DESC);
