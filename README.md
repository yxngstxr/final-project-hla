# Ticket sales: a data-intensive application

Selling a limited number of seats to many concurrent buyers. The business rules: a seat is never sold twice,
a repeated request never creates a second order, a failed payment returns the seats, the buyer gets a notification.

Diagrams (components, data flow, data model): [docs/architecture.md](docs/architecture.md).

## Run

Needs Docker (about 4 GB of memory) and Python 3 for the demo script.

```bash
docker compose up -d --build
python scripts/demo.py saga
```

Reset all data: `docker compose down -v`.

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `:8080/api/orders` | buy tickets (`Idempotency-Key` header) |
| GET | `:8080/api/orders/{id}?consistency=eventual\|strong` | order status |
| GET / POST | `:8080/api/shows` | list / create shows |
| GET | `:8080/api/shows/{id}/integrity` | invariant check: seats taken = seats held by orders |
| GET | `:8080/api/stats` | sales report (join, aggregation, window function) |
| GET | `:8082/api/notifications?customer=` | notifications of a customer |

```bash
curl -X POST localhost:8080/api/orders -H "Content-Type: application/json" -H "Idempotency-Key: abc-1" \
     -d '{"showId":1,"customer":"aida","quantity":2,"paymentMethod":"card","strategy":"atomic"}'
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
| Partitioning | orders: hash by `show_id`; notifications: range by time; Kafka: 6 partitions, key = order id | `partitions` |
| Transactions | ACID reservation, four concurrency strategies, outbox, saga with compensation | `oversell`, `saga`, `idempotency` |
| Distributed systems | at-least-once delivery, idempotent consumers, broker and service failures | `redelivery`, `poison`, `broker-down` |
| Consistency and consensus | read-your-writes via primary, eventual via replica, KRaft (Raft) controller quorum | `replica-lag`, `broker-down` |
| Event-driven architecture | domain events, two consumer groups, dead letter topics | `saga`, `redelivery`, `poison` |

Scale consumers (partitions are rebalanced between instances):

```bash
docker compose up -d --scale payment-service=2
```

## Decisions

| Decision | Why | Rejected alternative |
|---|---|---|
| PostgreSQL | seats and orders need multi-row ACID transactions and constraints | a document store: weaker cross-document guarantees for this case |
| Kafka | replicated, partitioned log; consumers can be rewound | RabbitMQ: messages are gone after acknowledgement |
| Avro + Schema Registry | compact binary, schema checked for compatibility | JSON: no contract between producer and consumer |
| Transactional outbox | no dual write: the database and Kafka cannot be committed atomically | publishing straight from the request: an event is lost if the process dies |
| Saga, not 2PC | services own their data; a payment must not hold locks in the order database | XA / two-phase commit: blocks while the coordinator is down |
| Conditional `UPDATE` by default | one statement, shortest lock | SERIALIZABLE: correct too, but needs retries of the whole transaction |
| Asynchronous replica | primary stays writable when the replica is down | synchronous: no lag, but writes stop with the standby |
| Explicit SQL (JdbcTemplate) | every query and lock is visible | ORM: hides them |

## Consistency guarantees

* Inside `orders`: atomic and durable; no overselling with `atomic`, `pessimistic`, `optimistic`.
* Between services: eventual consistency; an order is `PENDING` until the payment result arrives.
* Delivery is at-least-once; the effect is once, because every consumer is idempotent.
* Events of one order keep their order: same key, same partition.
* Replica reads can be stale; `?consistency=strong` reads the primary.

## Failures

| Failure | Behaviour |
|---|---|
| payment-service down | orders are accepted and stay `PENDING`; processed after restart |
| one Kafka broker down | new leaders elected, writes continue |
| two Kafka brokers down | no quorum; events wait in the outbox and are sent after recovery |
| replica down | eventual reads fail; strong reads and writes work |
| primary down | writes fail; the replica is promoted manually (`failover`) |
| duplicate request / duplicate message | detected by unique keys |
| broken message | moved to `<topic>.DLT`, the partition is not blocked |

## Known limitations

* One PostgreSQL server holds all three databases, and failover is manual (production: Patroni or a managed service).
* A dead-lettered order stays `PENDING` and keeps its seats until an operator replays the message.
* Partitioning is inside one PostgreSQL server; sharding by `show_id` across servers would be the next step.
* No authentication; passwords in the compose file are for local use only.
* Published outbox rows are not cleaned up.
