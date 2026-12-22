#!/bin/bash
# Raise the replication factor of CDC topics and Kafka Connect internal topics to 3
# (for clusters created before RF 3 was the default). Handles every partition of each topic.
# Run from project root: ./docker/scripts/increase-rf-to-3.sh

set -e

BOOTSTRAP="kafka1:29092,kafka2:29092,kafka3:29092"
BROKER="${BROKER:-kafka1}"
PATTERN='^(racdb|__orcl|__cflt|_connect-)'
REASSIGN_JSON="$(mktemp -t reassign-rf3.XXXXXX)"
trap 'rm -f "$REASSIGN_JSON"' EXIT

TOPICS=$(docker exec "$BROKER" kafka-topics --bootstrap-server $BOOTSTRAP --list 2>/dev/null | grep -E "$PATTERN" || true)
[ -n "$TOPICS" ] || { echo "No matching topics."; exit 0; }

# Build the plan: every partition gets replicas on brokers 1,2,3, rotated so leaders are spread out
entries=""
for topic in $TOPICS; do
  parts=$(docker exec "$BROKER" kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic "$topic" 2>/dev/null \
          | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -1)
  for ((p=0; p<${parts:-0}; p++)); do
    a=$(( p % 3 + 1 )); b=$(( (p + 1) % 3 + 1 )); c=$(( (p + 2) % 3 + 1 ))
    entries="$entries{\"topic\":\"$topic\",\"partition\":$p,\"replicas\":[$a,$b,$c]},"
  done
done
echo "{\"version\":1,\"partitions\":[${entries%,}]}" > "$REASSIGN_JSON"

echo "Topics: $(echo $TOPICS | wc -w | tr -d ' ')   partitions: $(grep -o '"partition"' "$REASSIGN_JSON" | wc -l | tr -d ' ')"
# Stream the plan in over stdin so the file is owned (and readable) by the container user
docker exec -i "$BROKER" sh -c "cat > /tmp/reassign-rf3.json" < "$REASSIGN_JSON"
docker exec "$BROKER" kafka-reassign-partitions --bootstrap-server $BOOTSTRAP \
  --execute --reassignment-json-file /tmp/reassign-rf3.json | grep -E "^Successfully" || { echo "Reassignment failed to start"; exit 1; }

echo "Waiting for the reassignment to complete..."
for i in $(seq 1 60); do
  out=$(docker exec "$BROKER" kafka-reassign-partitions --bootstrap-server $BOOTSTRAP \
        --verify --reassignment-json-file /tmp/reassign-rf3.json 2>/dev/null)
  echo "$out" | grep -q "is still in progress" || break
  sleep 5
done
echo "$out" | grep -E "still in progress|failed" && { echo "Reassignment not finished; re-run --verify later."; exit 1; }

echo "Done. Replication factor per topic:"
for topic in $TOPICS; do
  docker exec "$BROKER" kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic "$topic" 2>/dev/null \
    | awk '/^Topic:/ {for (i=1;i<=NF;i++) {if ($i=="Topic:") t=$(i+1); if ($i=="ReplicationFactor:") r=$(i+1)}; print "  " t "  RF=" r; exit}'
done
