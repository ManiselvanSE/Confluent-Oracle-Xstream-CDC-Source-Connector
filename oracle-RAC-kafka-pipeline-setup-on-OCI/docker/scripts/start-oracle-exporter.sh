#!/bin/bash
# Start the optional Oracle exporter (XStream/RAC metrics) and register it with Prometheus.
# Prerequisites: monitoring stack running; c##cdc_monitor created (oracle-database/19-create-monitoring-user.sql);
#                ORACLE_MONITOR_PASSWORD and ORACLE_MONITOR_CONNECT_STRING set in docker/.env
# Run from project root: ./docker/scripts/start-oracle-exporter.sh
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

docker compose -f "$DOCKER_DIR/docker-compose.yml" -f "$DOCKER_DIR/docker-compose.oracle-exporter.yml" \
  up -d --no-deps oracle-exporter
"$SCRIPT_DIR/enable-prometheus-target.sh" oracle-exporter

echo ""
echo "Check metrics: curl -s http://localhost:9161/metrics | grep -E '^oracledb_(xstream|rac)'"
echo "Logs:          docker logs oracle-exporter"
