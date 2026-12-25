-- One row per product in a store. This row is the only truth about stock.
CREATE TABLE IF NOT EXISTS stock (
    store_id   text   NOT NULL,
    product_id text   NOT NULL,
    total      bigint NOT NULL,
    available  bigint NOT NULL CHECK (available >= 0),
    reserved   bigint NOT NULL CHECK (reserved >= 0),
    sold       bigint NOT NULL CHECK (sold >= 0),
    -- Goes up by one on every change, so consumers can spot old events.
    version    bigint NOT NULL,
    PRIMARY KEY (store_id, product_id),
    -- The last line of defence against overselling: no unit can appear or vanish.
    CHECK (available + reserved + sold = total)
);

CREATE TABLE IF NOT EXISTS reservations (
    id         text        PRIMARY KEY,
    store_id   text        NOT NULL,
    product_id text        NOT NULL,
    user_id    text        NOT NULL,
    qty        bigint      NOT NULL CHECK (qty > 0),
    status     text        NOT NULL CHECK (status IN ('HELD', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (store_id, product_id) REFERENCES stock (store_id, product_id)
);

-- The Idempotency-Key a customer sent, if any. The same key gives the same hold.
ALTER TABLE reservations ADD COLUMN IF NOT EXISTS idem_key text;
CREATE UNIQUE INDEX IF NOT EXISTS reservations_idem
    ON reservations (store_id, product_id, user_id, idem_key) WHERE idem_key IS NOT NULL;

-- Lets the expiry job find overdue holds without scanning old reservations.
CREATE INDEX IF NOT EXISTS reservations_held ON reservations (expires_at) WHERE status = 'HELD';

-- Lets the restock report read only recent sales.
CREATE INDEX IF NOT EXISTS reservations_created ON reservations (created_at);

-- Where each store is, to find the nearest one that has a product.
CREATE TABLE IF NOT EXISTS stores (
    store_id text             PRIMARY KEY,
    lat      double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng      double precision NOT NULL CHECK (lng BETWEEN -180 AND 180)
);
