#!/bin/bash
# Complete migration - deploy connector (run on VM after Docker cluster is up)
# Usage: ./docker/scripts/complete-migration-on-vm.sh

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

CONNECTOR_JSON="$PROJECT_DIR/xstream-connector/oracle-xstream-rac-docker.json"
if [ ! -f "$CONNECTOR_JSON" ]; then
  echo "ERROR: $CONNECTOR_JSON not found."
  echo "  cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json"
  echo "  Then set database.password, database.hostname and database.service.name."
  exit 1
fi

echo "Deploying Oracle XStream connector..."
curl -s -X POST -H "Content-Type: application/json" \
  --max-time 180 \
  --data @"$CONNECTOR_JSON" \
  http://localhost:8083/connectors

echo ""
echo "Check status: curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq ."
