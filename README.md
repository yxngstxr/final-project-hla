# Gym booking: a data-intensive application

Selling a limited number of spots to many concurrent members. The business rules: a spot is never sold twice,
a repeated request never creates a second booking, a failed payment returns the spots, the member gets a notification.

Diagrams (components, data flow, data model): [docs/architecture.md](docs/architecture.md).

## Run

Needs Docker (about 4 GB of memory) and Python 3 for the demo script.

```bash
docker compose up -d --build
python scripts/demo.py saga
```

Reset all data: `docker compose down -v`.

## Web page

Open http://localhost:8080 after start. It shows the health of every component (services, primary, replica,
brokers, outbox, dead letters), the classes with free spots, a booking form, the latest bookings with their status,
and a rush test that fires 60 concurrent bookings at 20 spots with the chosen reservation strategy.

## Hosts and ports

Everything runs on one machine; nothing is exposed to the internet.

| Component | Address from the host | Address inside the Docker network |
|---|---|---|
| Web page and booking API | http://localhost:8080 | `booking-service:8080` |
| Notification API | http://localhost:8082 | `notification-service:8080` |
| Schema Registry | http://localhost:8081 | `schema-registry:8081` |
| Kafka UI (topics, messages, consumer groups) | http://localhost:8090 | `kafka-ui:8080` |
| PostgreSQL primary | `localhost:5433` | `postgres-primary:5432` |
| PostgreSQL replica | `localhost:5434` | `postgres-replica:5432` |
| Kafka brokers | not published | `kafka1:9092`, `kafka2:9092`, `kafka3:9092` |
| Payment service | not published (no API, scalable) | consumer of `booking-events` |

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `:8080/api/bookings` | book spots (`Idempotency-Key` header) |
| GET | `:8080/api/bookings` | latest bookings |
| GET | `:8080/api/status` | health of all components |
| GET | `:8080/api/bookings/{id}?consistency=eventual\|strong` | booking status |
| GET / POST | `:8080/api/classes` | list / create classes |
| GET | `:8080/api/classes/{id}/integrity` | invariant check: spots taken = spots held by bookings |
| GET | `:8080/api/stats` | sales report (join, aggregation, window function) |
| GET | `:8082/api/notifications?member=` | notifications of a member |

```bash
curl -X POST localhost:8080/api/bookings -H "Content-Type: application/json" -H "Idempotency-Key: abc-1" \
     -d '{"classId":1,"member":"aida","spots":2,"paymentMethod":"card","strategy":"atomic"}'
```

`paymentMethod`: `card` succeeds, `decline` fails, `poison` cannot be processed.
`strategy`: `atomic` (default), `pessimistic`, `optimistic`, `unsafe` (deliberately broken, for the demo).

## Course topics: where and how to demonstrate

| Topic | Implementation | Demo (`python scripts/demo.py ...`) |
|---|---|---|
| Reliability, scalability, maintainability | independent services, retries, DLT, consumer groups | `payment-down` |
| Data models and query languages | relational schema, JSONB documents, SQL with joins and window functions | `GET /api/stats` |
| Storage and retrieval | B-tree, partial and GIN indexes, WAL | `partitions` (EXPLAIN) |
| Encoding | JSON over HTTP, Avro between services, Schema Registry with backward compatibility | `schema` |
| Replication | PostgreSQL primary → replica (async); Kafka RF 3, min.insync.replicas 2 | `replica-lag`, `broker-down`, `failover` |
| Partitioning | bookings: hash by `class_id`; notifications: range by time; Kafka: 6 partitions, key = booking id | `partitions` |
| Transactions | ACID reservation, four concurrency strategies, outbox, saga with compensation | `oversell`, `saga`, `idempotency` |
| Distributed systems | at-least-once delivery, idempotent consumers, broker and service failures | `redelivery`, `poison`, `broker-down` |
| Consistency and consensus | read-your-writes via primary, eventual via replica, KRaft (Raft) controller quorum | `replica-lag`, `broker-down` |
| Event-driven architecture | domain events, two consumer groups, dead letter topics | `saga`, `redelivery`, `poison` |

Scale consumers (partitions are rebalanced between instances):

```bash
docker compose up -d --scale payment-service=2
```

## Storage, retrieval and encoding

* PostgreSQL keeps rows in heap pages with B-tree indexes and writes every change to the WAL first. The WAL gives
  durability and is also what streams to the replica. An LSM-tree store (Cassandra, RocksDB) would favour heavy
  writes, but here reads by key, constraints and in-place updates of free spots matter more.
* Kafka is an append-only log split into segments: sequential writes, consumers read by offset.
* Indexes follow the queries: unique `(class_id, idempotency_key)` for repeated requests, `id` for lookups,
  `(member, created_at)` for history, a partial index over unpublished outbox rows, GIN over JSONB details.
  Check any query with `EXPLAIN ANALYZE`.
* Encoding: JSON for people and the public API, JSONB for the outbox and notification details, Avro binary
  between services. A Kafka message carries only a schema id and the values; the schema lives in the registry.

## Decisions

| Decision | Why | Rejected alternative |
|---|---|---|
| PostgreSQL | spots and bookings need multi-row ACID transactions and constraints | a document store: weaker cross-document guarantees for this case |
| Kafka | replicated, partitioned log; consumers can be rewound | RabbitMQ: messages are gone after acknowledgement |
| Avro + Schema Registry | compact binary, schema checked for compatibility | JSON: no contract between producer and consumer |
| Transactional outbox | no dual write: the database and Kafka cannot be committed atomically | publishing straight from the request: an event is lost if the process dies |
| Saga, not 2PC | services own their data; a payment must not hold locks in the booking database | XA / two-phase commit: blocks while the coordinator is down |
| Conditional `UPDATE` by default | one statement, shortest lock | SERIALIZABLE: correct too, but needs retries of the whole transaction |
| Asynchronous replica | primary stays writable when the replica is down | synchronous: no lag, but writes stop with the standby |
| Explicit SQL (JdbcTemplate) | every query and lock is visible | ORM: hides them |

## Consistency guarantees

* Inside `bookings`: atomic and durable; no overselling with `atomic`, `pessimistic`, `optimistic`.
* Between services: eventual consistency; a booking is `PENDING` until the payment result arrives.
* Delivery is at-least-once; the effect is once, because every consumer is idempotent.
* Events of one booking keep their order: same key, same partition.
* Replica reads can be stale; `?consistency=strong` reads the primary.

## Failures

| Failure | Behaviour |
|---|---|
| payment-service down | bookings are accepted and stay `PENDING`; processed after restart |
| one Kafka broker down | new leaders elected, writes continue |
| two Kafka brokers down | no quorum; events wait in the outbox and are sent after recovery |
| replica down | eventual reads fail; strong reads and writes work |
| primary down | writes fail; the replica is promoted manually (`failover`) |
| duplicate request / duplicate message | detected by unique keys |
| broken message | moved to `<topic>.DLT`, the partition is not blocked |

## Known limitations

* One PostgreSQL server holds all three databases, and failover is manual (production: Patroni or a managed service).
* A dead-lettered booking stays `PENDING` and keeps its spots until an operator replays the message.
* Partitioning is inside one PostgreSQL server; sharding by `class_id` across servers would be the next step.
* No authentication; passwords in the compose file are for local use only.
* Published outbox rows are not cleaned up.
