# Downstream: CDC Topics → PostgreSQL

Kafka topics full of change events are only half the story. This optional part finishes the pipeline by keeping a **PostgreSQL** copy of the Oracle data up to date, including inserts, updates and deletes. PostgreSQL runs as a container on the connector VM (`docker/docker-compose.downstream.yml`, port 5432 bound to `127.0.0.1`).

There are two ways to apply the changes. Pick one:

| | **Option A: Python consumer** | **Option B: JDBC sink connector** |
|---|---|---|
| What | `cdc-consumer`, about 200 lines of Python ([`consumer/cdc_to_postgres.py`](consumer/cdc_to_postgres.py)) | Debezium JDBC sink connector running in the existing Kafka Connect worker |
| Source format | **JSON mode** (default): `racdb.*` topics, schemaless JSON | **Avro mode**: `racdb_avro.*` topics, Avro with Schema Registry |
| Target tables | `cdc_current` (latest row as JSONB, all tables) + `cdc_events` (full change history) | One **typed table per source table** (`numeric`, `timestamp`, PK from the key), created automatically |
| Best for | Learning how to apply CDC correctly; audit/history use cases | Production-style replication with no code |
| Start | `./docker/scripts/start-downstream.sh` | [Option B steps](#option-b-jdbc-sink-connector-avro-mode) |

```
                                     JSON mode (default)
Oracle RAC ─XStream─► Kafka Connect ─► racdb.ORDERMGMT.*      ─► cdc-consumer (Python) ──┐
                      (XStream source)                                                   ├─► PostgreSQL
                                     Avro mode (Schema Registry)                         │   (same VM)
                                     ─► racdb_avro.ORDERMGMT.* ─► JDBC sink (Connect) ───┘
```

> **Why not both at once?** An XStream outbound server serves **one** client, so only one source connector can run: either the JSON one or the Avro one. The JDBC sink needs records with schemas, which the default schemaless JSON doesn't carry, so the sink path uses Avro, the format recommended for production anyway. Full rationale: [Why two message formats](../README.md#why-two-message-formats-json-and-avro).

## Option A: Python consumer (JSON mode)

### What it teaches

| CDC concept | How the example handles it |
|-------------|----------------------------|
| **Change envelope** (`before`, `after`, `op`, `source`) | `op` = `r` snapshot, `c` insert, `u` update, `d` delete. Inserts and updates use `after`; deletes use `before` and the key. |
| **Current state vs history** | `cdc_current` holds the latest version of each row (like a replica). `cdc_events` keeps every change (an audit log or event history). |
| **At-least-once delivery** | After failovers or restarts, some events can arrive twice. Writes are **idempotent**: events are unique by topic/partition/offset, and state is upserted by primary key. Replays change nothing. |
| **Ordering** | Each change carries the Oracle **SCN**. An older change never overwrites a newer one (`WHERE EXCLUDED.scn >= cdc_current.scn`). |
| **Commit order** | Kafka offsets are committed only **after** the PostgreSQL transaction commits. A crash can re-apply a batch, which is safe, but it can never skip one. |
| **Tombstones** | Null-value records after deletes exist for Kafka log compaction; the consumer skips them. |
| **Schema-agnostic landing** | Row data is stored as `JSONB`, so new tables and columns arrive without DDL changes. |

---

### Run it

Prerequisite: the main cluster is running and the connector is producing to `racdb.*` topics.

```bash
# Set a password for the local PostgreSQL (docker/.env, see .env.example)
echo 'POSTGRES_PASSWORD=<choose-one>' >> docker/.env

./docker/scripts/start-downstream.sh
docker logs -f cdc-consumer        # "batch of N committed (applied=... skipped=...)"
```

On first start the consumer reads every CDC topic from the beginning (including snapshot records), then keeps up with live changes.

#### Explore

```bash
docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql
```

[`sql/explore.sql`](sql/explore.sql) shows row counts per table, events by operation, the latest changes, **end-to-end lag** (Oracle commit time → landed in PostgreSQL), and failover marker runs.

---

### Demo: insert, update, delete

In Oracle (as `ordermgmt` in the PDB):

```sql
INSERT INTO ordermgmt.mtx_transaction_items (
  transfer_id, party_id, user_type, entry_type, account_id, transfer_date, transaction_type,
  second_party, provider_id, txn_sequence_number, payment_type_id, second_party_provider_id,
  unique_seq_number, transfer_status, user_name)
VALUES ('TRF-DS-1', 'P001', 'REG', 'DR', 'ACC001', SYSDATE, 'TRANS',
        'P002', 1, 1, 1, 1, 'DS-DEMO-1', 'PEN', 'DownstreamDemo');
COMMIT;

UPDATE ordermgmt.mtx_transaction_items SET transfer_status = 'COM' WHERE unique_seq_number = 'DS-DEMO-1';
COMMIT;

DELETE FROM ordermgmt.mtx_transaction_items WHERE unique_seq_number = 'DS-DEMO-1';
COMMIT;
```

In PostgreSQL, run this after each step:

```bash
docker exec -i postgres psql -U cdc -d cdc <<'SQL'
SELECT last_op, data->>'TRANSFER_STATUS' AS status, scn
  FROM cdc_current WHERE pk->>'UNIQUE_SEQ_NUMBER' = 'DS-DEMO-1';
SELECT op, before->>'TRANSFER_STATUS' AS before, after->>'TRANSFER_STATUS' AS after, scn
  FROM cdc_events  WHERE pk->>'UNIQUE_SEQ_NUMBER' = 'DS-DEMO-1' ORDER BY id;
SQL
```

You'll see the row appear (`c`, `PEN`), change (`u`, `PEN → COM`), then disappear from `cdc_current` while all three events stay in `cdc_events`.

#### Combine with the RAC failover lab

Keep the consumer running during [docs/RAC-FAILOVER-LAB.md](../docs/RAC-FAILOVER-LAB.md). Afterwards, the last query in `explore.sql` shows, per run, `distinct_rows` (should equal the rows inserted) and `events_received` (higher if Kafka delivered duplicates). Duplicates in Kafka still give exactly one row per key in the target.

---

### Metrics

The consumer exposes Prometheus metrics on port 8000 (`start-downstream.sh` registers it with Prometheus):

| Metric | Use |
|--------|-----|
| `cdc_consumer_end_to_end_latency_seconds` (histogram) | Oracle change → committed in PostgreSQL; p50/p95/p99 on the Operations dashboard |
| `cdc_consumer_events_total{table,op}` | Apply rate per table and operation |
| `cdc_consumer_last_source_event_timestamp_seconds` | Data freshness |
| `cdc_consumer_last_commit_timestamp_seconds` | Liveness (alert `CDCDownstreamConsumerStuck`) |
| `cdc_consumer_records_skipped_total{reason}` | Tombstones and undecodable records |

See [monitoring/docs/OPERATIONAL-MONITORING.md](../monitoring/docs/OPERATIONAL-MONITORING.md#o3-latency-per-hop-and-end-to-end).

### Things to know before reusing this

- **Oracle `NUMBER` columns** show up as base64 strings (for example `"A+g="`) because the connector's default `decimal.handling.mode` is `precise` and schemas are disabled in the JSON converter. For readable values, set `"decimal.handling.mode": "string"` (or `double`) in the connector config (check the connector docs for your version), or use Avro/JSON Schema with Schema Registry so consumers get the type information.
- **Dates** arrive as epoch milliseconds (`TRANSFER_DATE: 1773641419000`).
- **Tables without a primary key** have no Kafka key; they're recorded in `cdc_events` only.
- **This is a teaching consumer.** For production, prefer a sink connector. [Option B](#option-b-jdbc-sink-connector-avro-mode) does the same thing with typed columns and no code. Or use a stream processor (Kafka Streams, Flink) when you need transformations or joins. The correctness rules above still apply: idempotent writes, SCN ordering, commit after write.

### Stop / clean up

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.downstream.yml stop postgres cdc-consumer
# Remove containers and data
docker compose -f docker/docker-compose.yml -f docker/docker-compose.downstream.yml rm -sf postgres cdc-consumer
docker volume rm docker_postgres-data

# To rebuild from scratch, also reset the consumer group (offsets live in Kafka, not PostgreSQL)
docker exec kafka1 kafka-consumer-groups --bootstrap-server kafka1:29092 \
  --group cdc-to-postgres --reset-offsets --to-earliest --all-topics --execute
```

---

## Option B: JDBC sink connector (Avro mode)

The [Debezium JDBC sink connector](https://debezium.io/documentation/reference/2.7/connectors/jdbc.html) is installed in the Connect image (`docker/Dockerfile.connect`). It reads the change-event envelope directly: it **upserts** by primary key, applies **deletes**, **creates tables** on first use, and maps Oracle types (`NUMBER` → `numeric`, `DATE` → `timestamp`).

### 1. Switch the source connector to Avro mode

The Avro config uses its own connector name and topic prefix (`racdb_avro`), so it never mixes with JSON-mode topics or offsets. It starts with a fresh snapshot.

```bash
cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI

# Stop the JSON-mode source (frees the XStream outbound server)
curl -s -X DELETE http://localhost:8083/connectors/oracle-xstream-rac-connector

# Avro-mode config: same Oracle settings as your JSON config, plus Avro converters
cp xstream-connector/oracle-xstream-rac-docker-avro.json.example xstream-connector/oracle-xstream-rac-docker-avro.json
vi xstream-connector/oracle-xstream-rac-docker-avro.json     # hostname, password, dbname, service.name (git-ignored)

./docker/scripts/precreate-topics.sh racdb_avro
./docker/scripts/deploy-connector.sh xstream-connector/oracle-xstream-rac-docker-avro.json
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector-avro/status | jq '.tasks[].state'
```

If your Connect image was built before the sink was added, rebuild it once: `docker compose -f docker/docker-compose.yml build connect && docker compose -f docker/docker-compose.yml up -d connect`.

### 2. Start PostgreSQL and deploy the sink

```bash
./docker/scripts/start-downstream.sh                   # PostgreSQL (+ the Python consumer, idle in Avro mode)
./docker/scripts/deploy-jdbc-sink.sh                   # reads POSTGRES_PASSWORD from docker/.env
curl -s http://localhost:8083/connectors/postgres-jdbc-sink/status | jq '.connector.state, .tasks[].state'
```

The sink config is [`jdbc-sink/postgres-jdbc-sink.json`](jdbc-sink/postgres-jdbc-sink.json). The password is injected at deploy time and never written to the file. Main settings:

| Setting | Value | Why |
|---------|-------|-----|
| `topics.regex` | `racdb_avro\..*ORDERMGMT\..*` | All Avro-mode CDC topics |
| `insert.mode` / `primary.key.mode` | `upsert` / `record_key` | Idempotent: replays and duplicates after a failover change nothing |
| `delete.enabled` | `true` | Oracle `DELETE` removes the row |
| `schema.evolution` | `basic` | Creates tables and adds new columns automatically |
| `table.name.format` | `${topic}` | Tables are named after topics, dots → underscores (e.g. `racdb_avro_ordermgmt_mtx_transaction_items`) |

### 3. Check the result

```bash
docker exec -i postgres psql -U cdc -d cdc -c '\dt racdb_avro*'
docker exec -i postgres psql -U cdc -d cdc -c \
  "SELECT unique_seq_number, transfer_status, requested_value, transfer_date FROM racdb_avro_ordermgmt_mtx_transaction_items ORDER BY transfer_date DESC LIMIT 5;"
```

Run the insert/update/delete from the [demo above](#demo-insert-update-delete) and watch the row change and then disappear. The failover lab works in Avro mode too: `FORMAT=avro ./docker/scripts/verify-cdc-sequence.sh <run_id> <rows>`.

### Monitoring

The Operations dashboard shows the sink as hop **5b Applied to PostgreSQL (JDBC sink)** (`cdc:jdbc_sink_write_rate`, from `kafka_connect_sink_task_metrics_*`). A failed sink task raises `CDCConnectorTaskFailed` with `connector="postgres-jdbc-sink"`.

### Switch back to JSON mode

```bash
curl -s -X DELETE http://localhost:8083/connectors/postgres-jdbc-sink
curl -s -X DELETE http://localhost:8083/connectors/oracle-xstream-rac-connector-avro
./docker/scripts/deploy-connector.sh                   # JSON-mode source again
```

> **Validated on real RAC** (reference deployment, Oracle 19.33): the XStream source in Avro mode emits standard Debezium envelopes (`racdb_avro.ORDERMGMT.ORDERS.Envelope`). The JDBC sink applied a 220,002-row snapshot in **16 s (~14K rows/s)**, and insert/update/delete on `MTX_TRANSACTION_ITEMS` showed up in a typed table (`numeric(19,0)`, `timestamp`, PK). During all four [failover scenarios](../docs/RAC-FAILOVER-LAB.md#reference-results) it applied every marker row exactly once. **Use Debezium JDBC sink 3.x:** 2.7.x fails on Confluent Platform 7.9 (Kafka 3.9) with `NoSuchMethodError: InternalSinkRecord.originalRecord()`. For comparison, the Python consumer (Option A) applied the same 220K-row burst at ~3.9K events/s, so it lagged up to 176K messages (p95 end-to-end latency 55 s) before catching up.
