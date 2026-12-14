# Architecture

## Components

```mermaid
flowchart LR
    client([Client])

    subgraph services[Services - Java 21, Spring Boot]
        order[order-service<br/>REST :8080]
        payment[payment-service<br/>simulated provider]
        notify[notification-service<br/>REST :8082]
    end

    subgraph kafka[Kafka - 3 brokers, KRaft]
        oe[[order-events<br/>6 partitions, RF 3]]
        pe[[payment-events<br/>6 partitions, RF 3]]
        dlt[[*.DLT<br/>dead letters]]
    end

    registry[Schema Registry :8081]

    subgraph pg[PostgreSQL 16]
        primary[(primary<br/>orders / payments / notifications)]
        replica[(replica<br/>read only)]
    end

    client -- JSON/HTTP --> order
    client -- JSON/HTTP --> notify
    order -- writes, strong reads --> primary
    order -- eventual reads --> replica
    primary -- WAL streaming, async --> replica
    order -- Avro: outbox relay --> oe
    oe -- group payment-service --> payment
    oe -- group notification-service --> notify
    payment -- Avro --> pe
    pe -- group order-service --> order
    payment -- failed messages --> dlt
    payment --> primary
    notify --> primary
    order -. schema ids .- registry
    payment -. schema ids .- registry
    notify -. schema ids .- registry
```

## Data flow of one purchase (choreography saga)

```mermaid
sequenceDiagram
    participant C as Client
    participant O as order-service
    participant DB as PostgreSQL
    participant K as Kafka
    participant P as payment-service
    participant N as notification-service

    C->>O: POST /api/orders (Idempotency-Key)
    O->>DB: one transaction: take seats + order PENDING + outbox row
    O-->>C: 202 Accepted (PENDING)
    O->>K: relay publishes OrderEvent CREATED
    K->>P: consume
    P->>DB: insert payment (order_id is the primary key)
    P->>K: PaymentEvent success / failure
    K->>O: consume
    alt success
        O->>DB: status CONFIRMED + outbox row
    else failure
        O->>DB: status CANCELLED + return seats + outbox row (compensation)
    end
    O->>K: OrderEvent CONFIRMED / CANCELLED
    K->>N: consume, deduplicate, store notification
```

## Data model

```mermaid
erDiagram
    SHOWS ||--o{ ORDERS : "has (orders DB)"
    SHOWS {
        bigint id PK
        text name
        int total_seats
        int available
        bigint price_cents
        bigint version
    }
    ORDERS {
        uuid id PK
        bigint show_id PK "partition key"
        text customer
        int quantity
        bigint amount_cents
        text status
        text idempotency_key
    }
    OUTBOX {
        bigint id PK
        text msg_key
        jsonb payload
        timestamptz published_at
    }
    PAYMENTS {
        uuid order_id PK "payments DB"
        bigint amount_cents
        text status
    }
    NOTIFICATIONS {
        bigint id PK
        timestamptz created_at PK "range partition key"
        uuid order_id
        jsonb details
    }
    PROCESSED_EVENTS {
        text event_id PK "notifications DB"
    }
```
