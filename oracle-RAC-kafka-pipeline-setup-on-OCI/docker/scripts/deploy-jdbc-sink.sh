#!/bin/bash
# Deploy (or update) the PostgreSQL JDBC sink connector (Avro mode).
# Prerequisites:
#   - Downstream PostgreSQL running:        ./docker/scripts/start-downstream.sh
#   - Source connector running in Avro mode: ./docker/scripts/deploy-connector.sh xstream-connector/oracle-xstream-rac-docker-avro.json
# Run from project root: ./docker/scripts/deploy-jdbc-sink.sh
# The PostgreSQL password comes from POSTGRES_PASSWORD (environment or docker/.env); it is never written to disk.
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
TEMPLATE="$PROJECT_DIR/downstream/jdbc-sink/postgres-jdbc-sink.json"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"

if [ -z "${POSTGRES_PASSWORD:-}" ] && [ -f "$PROJECT_DIR/docker/.env" ]; then
  POSTGRES_PASSWORD=$(grep -E '^POSTGRES_PASSWORD=' "$PROJECT_DIR/docker/.env" | tail -1 | cut -d= -f2-)
fi
POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-change-me}"   # same default as docker-compose.downstream.yml
command -v jq >/dev/null || { echo "jq is required (sudo dnf install -y jq)"; exit 1; }

NAME=$(jq -r .name "$TEMPLATE")
CONFIG=$(jq --arg pw "$POSTGRES_PASSWORD" '.config | .["connection.password"] = $pw' "$TEMPLATE")

echo "Deploying $NAME to $CONNECT_URL ..."
# PUT /config creates the connector or updates it in place (idempotent)
echo "$CONFIG" | curl -s -X PUT -H "Content-Type: application/json" --data @- \
  "$CONNECT_URL/connectors/$NAME/config" | jq '{name, type: .type, tasks: (.tasks | length)}' 2>/dev/null || true

echo ""
echo "Status: curl -s $CONNECT_URL/connectors/$NAME/status | jq ."
echo "Tables: docker exec -i postgres psql -U cdc -d cdc -c '\\dt'"
