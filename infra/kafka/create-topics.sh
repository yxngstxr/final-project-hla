#!/usr/bin/env bash
# Topics are created explicitly: 6 partitions, 3 replicas, at least 2 in sync for acks=all.
set -e
for topic in booking-events payment-events booking-events.DLT payment-events.DLT; do
  kafka-topics --bootstrap-server kafka1:9092 --create --if-not-exists \
    --topic "$topic" --partitions 6 --replication-factor 3 --config min.insync.replicas=2
done
