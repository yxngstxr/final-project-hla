#!/usr/bin/env python3
"""Demo scenarios for the defense. Run from the project root: python scripts/demo.py <scenario>"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

API = "http://localhost:8080/api"
NOTIFY = "http://localhost:8082/api"
REGISTRY = "http://localhost:8081"


def http(method, url, body=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"null")


def compose(*args, check=True):
    result = subprocess.run(["docker", "compose", *args], capture_output=True, text=True,
                            encoding="utf-8", errors="replace")
    if check and result.returncode != 0:
        sys.exit(result.stderr)
    return result.stdout.strip()


def psql(service, db, sql):
    return compose("exec", "-T", service, "psql", "-U", "postgres", "-d", db, "-c", sql)


def title(text):
    print(f"\n=== {text} ===")


def new_class(spots, price=10000):
    return http("POST", f"{API}/classes", {"name": f"Demo {uuid.uuid4().hex[:6]}",
                                         "capacity": spots, "priceCents": price})[1]["id"]


def booking(gym_class, method="card", strategy="atomic", spots=1, member="aida", key=None):
    headers = {"Idempotency-Key": key} if key else None
    return http("POST", f"{API}/bookings", {"classId": gym_class, "member": member, "spots": spots,
                                          "paymentMethod": method, "strategy": strategy}, headers)


def get_booking(booking_id, consistency="strong"):
    return http("GET", f"{API}/bookings/{booking_id}?consistency={consistency}")


def wait_final(booking_id, seconds=90):
    start = time.time()
    while time.time() - start < seconds:
        body = get_booking(booking_id)[1]
        if body["status"] != "PENDING":
            print(f"status={body['status']} reason={body['cancel_reason']} after {time.time() - start:.1f}s")
            return body
        time.sleep(0.3)
    print(f"still PENDING after {seconds}s")


def saga():
    gym_class = new_class(10)
    for method in ("card", "decline"):
        title(f"booking paid with '{method}'")
        code, body = booking(gym_class, method, spots=2, member=f"saga-{method}")
        print(f"HTTP {code} status={body['status']} id={body['id']}")
        final = wait_final(body["id"])
        print("stored in partition", final["db_partition"])
        time.sleep(1)
        for note in http("GET", f"{NOTIFY}/notifications?member=saga-{method}")[1][:1]:
            print("notification:", note["message"])
    title("spots: the declined booking returned them (compensation)")
    print(http("GET", f"{API}/classes/{gym_class}/integrity")[1])


def idempotency():
    gym_class = new_class(10)
    key = uuid.uuid4().hex
    title("the client sends the same request twice (retry after a timeout)")
    first, second = booking(gym_class, key=key)[1], booking(gym_class, key=key)[1]
    print("first :", first["id"])
    print("second:", second["id"])
    print(http("GET", f"{API}/classes/{gym_class}/integrity")[1])


def oversell():
    for strategy in ("unsafe", "atomic", "pessimistic", "optimistic"):
        gym_class = new_class(20)
        with ThreadPoolExecutor(30) as pool:
            codes = list(pool.map(lambda i: booking(gym_class, strategy=strategy, member=f"member{i}")[0], range(60)))
        check = http("GET", f"{API}/classes/{gym_class}/integrity")[1]
        title(f"{strategy}: 60 members, 20 spots")
        print(f"accepted={codes.count(202)} rejected={codes.count(409)} "
              f"held_by_bookings={check['held_by_bookings']} available={check['available']} "
              f"consistent={check['consistent']}")


def replica_lag():
    title("pause WAL replay on the replica (simulated replication lag)")
    psql("postgres-replica", "bookings", "SELECT pg_wal_replay_pause()")
    try:
        gym_class = new_class(5)
        body = booking(gym_class)[1]
        print("read from replica (eventual):", get_booking(body["id"], "eventual")[0])
        print("read from primary (strong)  :", get_booking(body["id"], "strong")[0])
        print(psql("postgres-primary", "bookings",
                   "SELECT client_addr, state, sync_state, pg_wal_lsn_diff(sent_lsn, replay_lsn) AS lag_bytes "
                   "FROM pg_stat_replication"))
    finally:
        psql("postgres-replica", "bookings", "SELECT pg_wal_replay_resume()")
    time.sleep(1)
    title("after resume")
    print("read from replica:", get_booking(body["id"], "eventual")[0])


def payment_down():
    title("stop payment-service")
    compose("stop", "payment-service")
    try:
        body = booking(new_class(5))[1]
        time.sleep(3)
        print("booking accepted, status:", get_booking(body["id"])[1]["status"])
    finally:
        title("start payment-service: it continues from its committed offset")
        compose("start", "payment-service")
    wait_final(body["id"])


def topic_state():
    print(compose("exec", "-T", "kafka1", "kafka-topics", "--bootstrap-server", "kafka1:9092",
                  "--describe", "--topic", "booking-events"))


def broker_down():
    gym_class = new_class(10)
    title("all brokers up")
    topic_state()
    try:
        title("stop kafka2: leaders move, ISR shrinks to 2, writes continue")
        compose("stop", "kafka2")
        time.sleep(10)
        topic_state()
        wait_final(booking(gym_class)[1]["id"])

        title("stop kafka3 too: no quorum, events wait in the outbox")
        compose("stop", "kafka3")
        body = booking(gym_class)[1]
        time.sleep(8)
        print("booking accepted, status:", get_booking(body["id"])[1]["status"])
        print(psql("postgres-primary", "bookings",
                   "SELECT count(*) AS unpublished_events FROM outbox WHERE published_at IS NULL"))
    finally:
        title("restart brokers")
        compose("start", "kafka2", "kafka3")
    wait_final(body["id"], 180)


def redelivery():
    title("rewind payment-service to the first offset: every booking event is delivered again")
    before = psql("postgres-primary", "payments", "SELECT count(*) AS payments FROM payments")
    compose("stop", "payment-service")
    try:
        time.sleep(5)
        print(compose("exec", "-T", "kafka1", "kafka-consumer-groups", "--bootstrap-server", "kafka1:9092",
                      "--group", "payment-service", "--topic", "booking-events",
                      "--reset-offsets", "--to-earliest", "--execute"))
    finally:
        compose("start", "payment-service")
    time.sleep(30)
    print("before:", before, sep="\n")
    print("after:", psql("postgres-primary", "payments", "SELECT count(*) AS payments FROM payments"), sep="\n")
    logs = compose("logs", "--since", "1m", "payment-service")
    print("duplicates skipped:", logs.count("not charging again"))


def poison():
    body = booking(new_class(5), method="poison")[1]
    time.sleep(3)
    title("the message cannot be processed: it goes to the dead letter topic")
    print("booking status:", get_booking(body["id"])[1]["status"])
    print(compose("exec", "-T", "kafka1", "kafka-get-offsets", "--bootstrap-server", "kafka1:9092",
                  "--topic", "booking-events.DLT"))
    title("why it was rejected (headers added by the consumer)")
    headers = compose("exec", "-T", "kafka1", "kafka-console-consumer", "--bootstrap-server", "kafka1:9092",
                      "--topic", "booking-events.DLT", "--from-beginning", "--max-messages", "1",
                      "--property", "print.headers=true", "--property", "print.value=false")
    for header in headers.split(","):
        if header.startswith(("kafka_dlt-original-topic", "kafka_dlt-exception-message")):
            print(header[:200])


def partitions():
    title("bookings per PostgreSQL partition")
    print(psql("postgres-primary", "bookings",
               "SELECT tableoid::regclass AS partition, count(*), count(DISTINCT class_id) AS classes "
               "FROM bookings GROUP BY 1 ORDER BY 1"))
    title("query with the partition key touches one partition")
    print(psql("postgres-primary", "bookings", "EXPLAIN SELECT * FROM bookings WHERE class_id = 1"))
    title("query without it probes all four")
    print(psql("postgres-primary", "bookings",
               "EXPLAIN SELECT * FROM bookings WHERE id = '00000000-0000-0000-0000-000000000000'"))
    title("Kafka consumer group: partitions and offsets")
    print(compose("exec", "-T", "kafka1", "kafka-consumer-groups", "--bootstrap-server", "kafka1:9092",
                  "--describe", "--group", "payment-service"))


def schema():
    title("registered Avro schemas")
    print(http("GET", f"{REGISTRY}/subjects")[1])
    latest = http("GET", f"{REGISTRY}/subjects/booking-events-value/versions/latest")[1]
    print("booking-events-value version", latest["version"], "id", latest["id"])
    for label, field in (("new field WITH default", {"name": "currency", "type": "string", "default": "KZT"}),
                         ("new field WITHOUT default", {"name": "currency", "type": "string"})):
        changed = json.loads(latest["schema"])
        changed["fields"].append(field)
        result = http("POST", f"{REGISTRY}/compatibility/subjects/booking-events-value/versions/latest",
                      {"schema": json.dumps(changed)},
                      {"Content-Type": "application/vnd.schemaregistry.v1+json"})[1]
        print(f"{label}: compatible={result['is_compatible']}")


def failover():
    title("primary dies")
    compose("stop", "postgres-primary")
    print("eventual read still works from the replica:", http("GET", f"{API}/classes")[0])
    title("manual failover: promote the replica")
    print(compose("exec", "-T", "postgres-replica", "pg_ctl", "promote", "-D", "/var/lib/postgresql/data"))
    print(psql("postgres-replica", "bookings",
               "SELECT pg_is_in_recovery() AS still_replica, count(*) AS bookings_kept FROM bookings"))
    print("Services still point at the old primary. Reset the stand: docker compose down -v && docker compose up -d")


SCENARIOS = {f.__name__.replace("_", "-"): f for f in
             (saga, idempotency, oversell, partitions, replica_lag, payment_down, broker_down,
              redelivery, poison, schema, failover)}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in SCENARIOS:
        sys.exit(f"usage: python scripts/demo.py [{'|'.join(SCENARIOS)}]")
    SCENARIOS[sys.argv[1]]()
