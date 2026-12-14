#!/bin/sh
# Streaming replica: on first start clone the primary; -R writes standby.signal and primary_conninfo.
set -e
PGDATA=/var/lib/postgresql/data
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until pg_basebackup -h postgres-primary -U replicator -D "$PGDATA" -R -X stream; do
    echo "primary not ready, retrying"; sleep 2
  done
  chmod 700 "$PGDATA"
fi
exec postgres -D "$PGDATA"
