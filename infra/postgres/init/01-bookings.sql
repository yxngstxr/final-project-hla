\connect bookings bookings

CREATE TABLE classes (
    id          BIGSERIAL PRIMARY KEY,
    name        TEXT    NOT NULL,
    capacity INT     NOT NULL CHECK (capacity > 0),
    available   INT     NOT NULL CHECK (available >= 0),
    price_cents BIGINT  NOT NULL CHECK (price_cents > 0),
    version     BIGINT  NOT NULL DEFAULT 0          -- used by optimistic locking
);

-- Hash partitioned by class_id: all bookings of one class live in one partition.
-- The partition key must be part of every unique constraint.
CREATE TABLE bookings (
    id              UUID        NOT NULL,
    class_id         BIGINT      NOT NULL REFERENCES classes (id),
    member        TEXT        NOT NULL,
    spots        INT         NOT NULL CHECK (spots BETWEEN 1 AND 10),
    amount_cents    BIGINT      NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
    cancel_reason   TEXT,
    idempotency_key TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (class_id, id),
    UNIQUE (class_id, idempotency_key)
) PARTITION BY HASH (class_id);

CREATE TABLE bookings_p0 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE bookings_p1 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE bookings_p2 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE bookings_p3 PARTITION OF bookings FOR VALUES WITH (MODULUS 4, REMAINDER 3);

-- Local secondary indexes (one B-tree per partition).
CREATE INDEX bookings_id_idx ON bookings (id);
CREATE INDEX bookings_member_idx ON bookings (member, created_at DESC);

-- Transactional outbox: written in the same transaction as the business change.
CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    msg_key      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

INSERT INTO classes (name, capacity, available, price_cents) VALUES
    ('Morning Yoga', 20, 20, 300000),
    ('CrossFit Basics', 12, 12, 450000),
    ('Boxing Sparring',  8,  8,  500000);
