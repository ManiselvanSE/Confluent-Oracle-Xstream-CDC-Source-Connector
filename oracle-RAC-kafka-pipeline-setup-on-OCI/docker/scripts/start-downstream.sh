#!/bin/bash
# Start the optional downstream example (PostgreSQL + CDC consumer) next to the running cluster.
# Run from project root: ./docker/scripts/start-downstream.sh
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCKER_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

docker compose -f "$DOCKER_DIR/docker-compose.yml" -f "$DOCKER_DIR/docker-compose.downstream.yml" \
  up -d --no-deps --build postgres cdc-consumer   # --no-deps: never recreate running brokers (e.g. with the monitoring overlay)
"$SCRIPT_DIR/enable-prometheus-target.sh" cdc-consumer

echo ""
echo "Consumer logs:  docker logs -f cdc-consumer"
echo "Query target:   docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql"
echo "Stop:           docker compose -f docker/docker-compose.yml -f docker/docker-compose.downstream.yml stop postgres cdc-consumer"
