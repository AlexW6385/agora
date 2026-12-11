-- Each book keeps its own live statistics, updated in the transaction of every
-- fill, so reading an event's odds, volume and open interest is one row read
-- instead of a sum over all of its trades and positions.
ALTER TABLE books
    ADD COLUMN last_price BIGINT NOT NULL DEFAULT 0,    -- YES price of the latest trade; 0 before any
    ADD COLUMN volume BIGINT NOT NULL DEFAULT 0,        -- shares traded in total
    ADD COLUMN open_interest BIGINT NOT NULL DEFAULT 0; -- complete sets outstanding

UPDATE books b SET
    last_price = COALESCE((SELECT t.price FROM trades t WHERE t.market_id = b.market_id ORDER BY t.seq DESC LIMIT 1), 0),
    volume = COALESCE((SELECT sum(t.quantity) FROM trades t WHERE t.market_id = b.market_id), 0),
    open_interest = COALESCE((SELECT sum(p.yes + p.yes_held) FROM positions p WHERE p.market_id = b.market_id), 0);
