\connect orders orders

CREATE TABLE shows (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT    NOT NULL,
    total_seats INT     NOT NULL CHECK (total_seats > 0),
    available   INT     NOT NULL CHECK (available >= 0),
    price_cents BIGINT  NOT NULL CHECK (price_cents > 0),
    version     BIGINT  NOT NULL DEFAULT 0          -- used by optimistic locking
);

-- Hash partitioned by show_id: all orders of one show live in one partition.
-- The partition key must be part of every unique constraint.
CREATE TABLE orders (
    id              UUID        NOT NULL,
    show_id         BIGINT      NOT NULL REFERENCES shows (id),
    customer        TEXT        NOT NULL,
    quantity        INT         NOT NULL CHECK (quantity BETWEEN 1 AND 10),
    amount_cents    BIGINT      NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
    cancel_reason   TEXT,
    idempotency_key TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (show_id, id),
    UNIQUE (show_id, idempotency_key)
) PARTITION BY HASH (show_id);

CREATE TABLE orders_p0 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE orders_p1 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE orders_p2 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE orders_p3 PARTITION OF orders FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- Local secondary indexes (one B-tree per partition).
CREATE INDEX orders_id_idx ON orders (id);
CREATE INDEX orders_customer_idx ON orders (customer, created_at DESC);

-- Transactional outbox: written in the same transaction as the business change.
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    msg_key      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

INSERT INTO shows (name, total_seats, available, price_cents) VALUES
    ('Dimash Live in Astana', 100, 100, 2500000),
    ('Ninety One World Tour', 500, 500, 1500000),
    ('Jazz Night Almaty',      50,  50,  800000);
