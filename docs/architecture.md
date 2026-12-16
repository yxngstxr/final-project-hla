# Architecture

## Components

```mermaid
flowchart LR
    client([Client])

    subgraph services[Services - Java 21, Spring Boot]
        booking[booking-service<br/>REST :8080]
        payment[payment-service<br/>simulated provider]
        notify[notification-service<br/>REST :8082]
    end

    subgraph kafka[Kafka - 3 brokers, KRaft]
        oe[[booking-events<br/>6 partitions, RF 3]]
        pe[[payment-events<br/>6 partitions, RF 3]]
        dlt[[*.DLT<br/>dead letters]]
    end

    registry[Schema Registry :8081]

    subgraph pg[PostgreSQL 16]
        primary[(primary<br/>bookings / payments / notifications)]
        replica[(replica<br/>read only)]
    end

    client -- JSON/HTTP --> booking
    client -- JSON/HTTP --> notify
    booking -- writes, strong reads --> primary
    booking -- eventual reads --> replica
    primary -- WAL streaming, async --> replica
    booking -- Avro: outbox relay --> oe
    oe -- group payment-service --> payment
    oe -- group notification-service --> notify
    payment -- Avro --> pe
    pe -- group booking-service --> booking
    payment -- failed messages --> dlt
    payment --> primary
    notify --> primary
    booking -. schema ids .- registry
    payment -. schema ids .- registry
    notify -. schema ids .- registry
```

## Data flow of one purchase (choreography saga)

```mermaid
sequenceDiagram
    participant C as Client
    participant O as booking-service
    participant DB as PostgreSQL
    participant K as Kafka
    participant P as payment-service
    participant N as notification-service

    C->>O: POST /api/bookings (Idempotency-Key)
    O->>DB: one transaction: take spots + booking PENDING + outbox row
    O-->>C: 202 Accepted (PENDING)
    O->>K: relay publishes BookingEvent CREATED
    K->>P: consume
    P->>DB: insert payment (booking_id is the primary key)
    P->>K: PaymentEvent success / failure
    K->>O: consume
    alt success
        O->>DB: status CONFIRMED + outbox row
    else failure
        O->>DB: status CANCELLED + return spots + outbox row (compensation)
    end
    O->>K: BookingEvent CONFIRMED / CANCELLED
    K->>N: consume, deduplicate, store notification
```

## Data model

```mermaid
erDiagram
    CLASSES ||--o{ BOOKINGS : "has (bookings DB)"
    CLASSES {
        bigint id PK
        text name
        int capacity
        int available
        bigint price_cents
        bigint version
    }
    BOOKINGS {
        uuid id PK
        bigint class_id PK "partition key"
        text member
        int spots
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
        uuid booking_id PK "payments DB"
        bigint amount_cents
        text status
    }
    NOTIFICATIONS {
        bigint id PK
        timestamptz created_at PK "range partition key"
        uuid booking_id
        jsonb details
    }
    PROCESSED_EVENTS {
        text event_id PK "notifications DB"
    }
```
