\connect payments payments

-- booking_id as primary key makes payment processing idempotent.
CREATE TABLE payments (
    booking_id     UUID PRIMARY KEY,
    amount_cents BIGINT      NOT NULL,
    status       TEXT        NOT NULL CHECK (status IN ('COMPLETED', 'FAILED')),
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
