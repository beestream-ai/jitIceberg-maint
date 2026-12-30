#!/usr/bin/env bash
# GDPR erasure of a list of customers from an Iceberg table, with proof:
#   1. jitmaint erase --dry-run  how many rows hold the keys
#   2. jitmaint erase            delete as deletion vectors, compact the files that held them, expire older snapshots
#                            and delete the replaced files, then read every live file back: no erased row may be
#                            read or stored, and no replaced file may be left
# Keep erase.json as the record of the erasure (time, rows, verified=yes).
#   examples/gdpr-erasure.sh <table location> <key column> <keys file>
set -euo pipefail
TABLE="$1" COLUMN="$2" KEYS="$3"
jitmaint erase --table-path "$TABLE" --column "$COLUMN" --keys "$KEYS" --dry-run
jitmaint erase --table-path "$TABLE" --column "$COLUMN" --keys "$KEYS" --json erase.json
echo "record: erase.json"
