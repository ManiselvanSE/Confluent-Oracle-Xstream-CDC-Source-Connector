#!/bin/bash
# RAC failover lab: run the sequenced marker load and automatically resume it
# if the database session is killed (for example when its RAC instance is aborted).
#
# Usage: ORDMGMT_PWD='<password>' ./run-failover-marker-load.sh <run_id> [rows] [sleep_ms]
#   run_id   : letters/digits/underscore, max 20 chars (e.g. abort1)
#   rows     : total marker rows to commit (default 3000)
#   sleep_ms : pause between commits (default 100 -> ~10 rows/sec, ~5 min run)
#
# Requires SQL*Plus and tnsnames.ora with the XSTRPDB alias (copy tnsnames.ora.example).
# Verify on the Kafka side with: ./docker/scripts/verify-cdc-sequence.sh <run_id> <rows>

set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

RUN_ID="${1:?Usage: $0 <run_id> [rows] [sleep_ms]}"
ROWS="${2:-3000}"
SLEEP_MS="${3:-100}"
ORACLE_USER="${ORACLE_USER:-ordermgmt}"
ORACLE_PWD="${ORDMGMT_PWD:?Set ORDMGMT_PWD to the ordermgmt password}"
MAX_ATTEMPTS="${MAX_ATTEMPTS:-30}"
RETRY_WAIT_S="${RETRY_WAIT_S:-5}"

export LD_LIBRARY_PATH="${ORACLE_INSTANTCLIENT_PATH:-/opt/oracle/instantclient/instantclient_19_30}:${LD_LIBRARY_PATH:-}"
export PATH="${ORACLE_INSTANTCLIENT_PATH:-/opt/oracle/instantclient/instantclient_19_30}:$PATH"
export TNS_ADMIN="${TNS_ADMIN:-$SCRIPT_DIR}"

LOG="$(mktemp -t failover-load.XXXXXX)"
trap 'rm -f "$LOG"' EXIT

for attempt in $(seq 1 "$MAX_ATTEMPTS"); do
  echo "[$(date +%H:%M:%S)] attempt $attempt: run=$RUN_ID rows=$ROWS sleep_ms=$SLEEP_MS"
  # Password is passed on stdin, not the command line, so it does not show in `ps`.
  sqlplus -S /nolog <<SQLEOF 2>&1 | tee "$LOG"
WHENEVER SQLERROR EXIT FAILURE
WHENEVER OSERROR EXIT FAILURE
CONNECT $ORACLE_USER/"$ORACLE_PWD"@XSTRPDB
@18-failover-marker-load.sql $RUN_ID $ROWS $SLEEP_MS
SQLEOF
  rc=${PIPESTATUS[0]}
  if [ "$rc" -eq 0 ]; then
    echo "[$(date +%H:%M:%S)] done."
    exit 0
  fi
  # Do not retry errors that a failover cannot fix (and that would lock the account).
  if grep -qE 'ORA-01017|ORA-28000|ORA-20001|ORA-00942|SP2-0310' "$LOG"; then
    echo "Non-retryable error (credentials, run_id or missing table/script). Stopping." >&2
    exit 1
  fi
  echo "[$(date +%H:%M:%S)] session ended with an error (expected during an instance failover). Reconnecting in ${RETRY_WAIT_S}s via SCAN..."
  sleep "$RETRY_WAIT_S"
done

echo "Gave up after $MAX_ATTEMPTS attempts." >&2
exit 1
