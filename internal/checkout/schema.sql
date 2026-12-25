-- The status of an order is also the state of its saga: it says what to do next.
CREATE TABLE IF NOT EXISTS orders (
    id             text        PRIMARY KEY,
    user_id        text        NOT NULL,
    -- One order per reservation, so one hold can never be paid for twice.
    reservation_id text        NOT NULL UNIQUE,
    store_id       text        NOT NULL,
    product_id     text        NOT NULL,
    qty            bigint      NOT NULL,
    amount         bigint      NOT NULL, -- in paise
    scenario       text        NOT NULL,
    status         text        NOT NULL,
    reason         text        NOT NULL DEFAULT '',
    pay_by         timestamptz NOT NULL,
    -- When a worker should look at this order next. NULL once it is finished.
    next_at        timestamptz,
    attempts       int         NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);
-- The id that every log line about this purchase shares.
ALTER TABLE orders ADD COLUMN IF NOT EXISTS request_id text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS orders_due ON orders (next_at) WHERE next_at IS NOT NULL;

-- Remembers which reservation each Idempotency-Key was first used for.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    user_id        text        NOT NULL,
    key            text        NOT NULL,
    reservation_id text        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);
