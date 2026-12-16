#!/bin/sh
# Replication user for the standby and one owner + database per service.
set -e
psql -v ON_ERROR_STOP=1 -U postgres <<SQL
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator';
CREATE ROLE bookings LOGIN PASSWORD 'bookings';
CREATE ROLE payments LOGIN PASSWORD 'payments';
CREATE ROLE notifications LOGIN PASSWORD 'notifications';
CREATE DATABASE bookings OWNER bookings;
CREATE DATABASE payments OWNER payments;
CREATE DATABASE notifications OWNER notifications;
SQL
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
