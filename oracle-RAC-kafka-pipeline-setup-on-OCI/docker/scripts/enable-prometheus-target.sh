#!/bin/bash
# Enable an optional Prometheus scrape target and reload Prometheus (if running).
# Usage: ./docker/scripts/enable-prometheus-target.sh <oracle-exporter|cdc-consumer>
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROM_DIR="$(cd "$SCRIPT_DIR/../../monitoring/prometheus" && pwd)"
NAME="${1:?Usage: $0 <oracle-exporter|cdc-consumer>}"

[ -f "$PROM_DIR/optional/$NAME.yml" ] || { echo "Unknown target: $NAME" >&2; exit 1; }
cp "$PROM_DIR/optional/$NAME.yml" "$PROM_DIR/scrape.d/$NAME.yml"
if curl -s -o /dev/null -X POST --max-time 5 http://localhost:9090/-/reload; then
  echo "Prometheus target '$NAME' enabled and Prometheus reloaded."
else
  echo "Prometheus target '$NAME' enabled (Prometheus not running; it will be picked up on start)."
fi
