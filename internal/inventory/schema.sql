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

-- Lets the expiry job find overdue holds without scanning old reservations.
CREATE INDEX IF NOT EXISTS reservations_held ON reservations (expires_at) WHERE status = 'HELD';

-- Events saved in the same transaction as the change they describe.
CREATE TABLE IF NOT EXISTS outbox (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_key    text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
