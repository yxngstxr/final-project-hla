\connect notifications notifications

-- Deduplication of redelivered events.
CREATE TABLE processed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Append-only log, range partitioned by time: old months can be dropped instantly.
CREATE TABLE notifications (
    id         BIGSERIAL,
    order_id   UUID        NOT NULL,
    customer   TEXT        NOT NULL,
    message    TEXT        NOT NULL,
    details    JSONB       NOT NULL,          -- semi-structured document inside a relational table
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE notifications_2026_12 PARTITION OF notifications FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE notifications_2027_01 PARTITION OF notifications FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE notifications_default PARTITION OF notifications DEFAULT;

CREATE INDEX notifications_customer_idx ON notifications (customer, created_at DESC);
CREATE INDEX notifications_details_idx ON notifications USING GIN (details);
