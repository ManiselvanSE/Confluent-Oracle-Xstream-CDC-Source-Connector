#!/bin/bash
# RAC failover lab: read the CDC topic and check a marker run for gaps and duplicates.
#
# Usage: ./docker/scripts/verify-cdc-sequence.sh <run_id> <expected_rows> [topic]
#   topic defaults to racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS
#   (some setups name it racdb.XSTRPDB.ORDERMGMT.MTX_TRANSACTION_ITEMS; check with kafka-topics --list)
#
# Reads the whole topic from the beginning, so it can take a while on large topics.

set -eu   # no pipefail: the result is the checker's exit code, not the consumer's timeout status
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

RUN_ID="${1:?Usage: $0 <run_id> <expected_rows> [topic]}"
EXPECTED="${2:?Usage: $0 <run_id> <expected_rows> [topic]}"
TOPIC="${3:-racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS}"
BOOTSTRAP="${BOOTSTRAP:-kafka1:29092,kafka2:29092,kafka3:29092}"
IDLE_TIMEOUT_MS="${IDLE_TIMEOUT_MS:-20000}"

# Use whichever broker container is up (one may be stopped during scenario C).
BROKER=""
for b in kafka1 kafka2 kafka3; do
  if docker ps --format '{{.Names}}' | grep -qx "$b"; then BROKER="$b"; break; fi
done
[ -n "$BROKER" ] || { echo "No Kafka broker container running." >&2; exit 2; }

echo "Reading $TOPIC via $BROKER (stops after ${IDLE_TIMEOUT_MS}ms with no new records)..."
docker exec "$BROKER" kafka-console-consumer \
    --bootstrap-server "$BOOTSTRAP" \
    --topic "$TOPIC" \
    --from-beginning \
    --timeout-ms "$IDLE_TIMEOUT_MS" 2>/dev/null \
  | grep -F "\"FO-${RUN_ID}-" \
  | python3 "$SCRIPT_DIR/verify_cdc_sequence.py" "$RUN_ID" "$EXPECTED"
