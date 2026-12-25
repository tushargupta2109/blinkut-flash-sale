-- One charge per order. The primary key is what makes a double charge impossible.
CREATE TABLE IF NOT EXISTS charges (
    order_id   text        PRIMARY KEY,
    id         text        NOT NULL,
    amount     bigint      NOT NULL,
    scenario   text        NOT NULL,
    status     text        NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'REFUNDED')),
    -- When to act next: finish the charge, or try the webhook again. NULL means never.
    next_at    timestamptz,
    attempts   int         NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE charges ADD COLUMN IF NOT EXISTS request_id text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS charges_due ON charges (next_at) WHERE next_at IS NOT NULL;
