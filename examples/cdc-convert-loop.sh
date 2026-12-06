#!/usr/bin/env bash
# Keep a change-data-capture table fast to read: convert the equality deletes a CDC writer (Flink, Debezium)
# keeps adding into deletion vectors, every INTERVAL seconds. A conversion that meets a concurrent delete fails
# its commit and leaves the table as it was; the next round picks the delete up.
#   examples/cdc-convert-loop.sh <table location> [interval seconds]
set -uo pipefail
TABLE="$1" INTERVAL="${2:-60}"
while true; do
  jitmaint convert --table-path "$TABLE" || echo "conversion skipped this round (concurrent commit); retrying"
  sleep "$INTERVAL"
done
