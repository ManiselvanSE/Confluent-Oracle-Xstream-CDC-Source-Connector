#!/bin/bash
# Deploy Oracle XStream connector to Connect (Docker)
# Run from project root: ./docker/scripts/deploy-connector.sh
# Requires: xstream-connector/oracle-xstream-rac-docker.json (copy from the .example template and set credentials)

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Optional argument: path to a connector config, e.g. the Avro-mode config
#   ./docker/scripts/deploy-connector.sh xstream-connector/oracle-xstream-rac-docker-avro.json
if [ -n "${1:-}" ]; then
  CONNECTOR_JSON="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
  [ -f "$CONNECTOR_JSON" ] || { echo "ERROR: $1 not found (copy it from the matching .example and set credentials)."; exit 1; }
else
  CONNECTOR_JSON="$PROJECT_DIR/xstream-connector/oracle-xstream-rac-docker.json"
fi
if [ ! -f "$CONNECTOR_JSON" ]; then
  CONNECTOR_JSON="$PROJECT_DIR/xstream-connector/oracle-xstream-rac.json"
fi
if [ ! -f "$CONNECTOR_JSON" ]; then
  echo "ERROR: Connector config not found."
  echo "  cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json"
  echo "  Then edit xstream-connector/oracle-xstream-rac-docker.json with database credentials"
  echo "  Run this script again."
  exit 1
fi

echo "Deploying connector from $CONNECTOR_JSON..."
curl -s -X POST -H "Content-Type: application/json" \
  --data @"$CONNECTOR_JSON" \
  http://localhost:8083/connectors

echo ""
NAME=$(jq -r .name "$CONNECTOR_JSON" 2>/dev/null || echo oracle-xstream-rac-connector)
echo "Check status: curl -s http://localhost:8083/connectors/$NAME/status | jq ."
