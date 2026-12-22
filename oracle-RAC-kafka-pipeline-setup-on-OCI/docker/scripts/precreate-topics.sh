#!/bin/bash
# Pre-create CDC topics on the 3-broker cluster (replication factor 3)
# Run from project root:
#   ./docker/scripts/precreate-topics.sh               # JSON mode (topic prefix racdb)
#   ./docker/scripts/precreate-topics.sh racdb_avro    # Avro mode (JDBC sink path)

set -e

PREFIX="${1:-racdb}"
BOOTSTRAP="localhost:9092"
KAFKA_TOPICS="docker exec kafka1 kafka-topics"
TABLES="REGIONS COUNTRIES LOCATIONS WAREHOUSES EMPLOYEES PRODUCT_CATEGORIES PRODUCTS CUSTOMERS CONTACTS ORDERS ORDER_ITEMS INVENTORIES NOTES MTX_TRANSACTION_ITEMS"

echo "Pre-creating CDC topics for prefix '$PREFIX' (replication-factor=3)..."

topics="__orcl-schema-changes.$PREFIX __cflt-oracle-heartbeat.$PREFIX"
for t in $TABLES; do topics="$topics $PREFIX.ORDERMGMT.$t"; done
# Some connector versions include the PDB name in the topic
topics="$topics $PREFIX.XSTRPDB.ORDERMGMT.REGIONS $PREFIX.XSTRPDB.ORDERMGMT.MTX_TRANSACTION_ITEMS"

for topic in $topics; do
  $KAFKA_TOPICS --bootstrap-server $BOOTSTRAP --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 3 2>/dev/null || true
done

echo "Done."
