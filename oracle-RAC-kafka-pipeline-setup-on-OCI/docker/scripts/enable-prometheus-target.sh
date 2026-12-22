#!/bin/bash
# Enable an optional Prometheus scrape target and reload Prometheus (if running).
# Usage: ./docker/scripts/enable-prometheus-target.sh <oracle-exporter|cdc-consumer>
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROM_DIR="$(cd "$SCRIPT_DIR/../../monitoring/prometheus" && pwd)"
NAME="${1:?Usage: $0 <oracle-exporter|cdc-consumer>}"

[ -f "$PROM_DIR/optional/$NAME.yml" ] || { echo "Unknown target: $NAME" >&2; exit 1; }
cp "$PROM_DIR/optional/$NAME.yml" "$PROM_DIR/scrape.d/$NAME.yml"
# Prometheus runs as "nobody" in its container: the file must be world-readable whatever the umask
chmod 644 "$PROM_DIR/scrape.d/$NAME.yml"
code=$(curl -s -o /tmp/prom-reload.out -w "%{http_code}" -X POST --max-time 5 http://localhost:9090/-/reload || true)
case "$code" in
  200) echo "Prometheus target '$NAME' enabled and Prometheus reloaded." ;;
  000) echo "Prometheus target '$NAME' enabled (Prometheus not running; it will be picked up on start)." ;;
  *)   echo "ERROR: Prometheus reload failed (HTTP $code): $(cat /tmp/prom-reload.out)" >&2
       echo "       Check: docker logs prometheus | tail" >&2; exit 1 ;;
esac
