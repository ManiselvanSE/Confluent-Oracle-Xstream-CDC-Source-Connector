# Downstream Example: CDC Topics → PostgreSQL

Kafka topics full of change events are only half the story. This optional example finishes the pipeline: a small Python consumer reads the Oracle CDC topics and keeps a **PostgreSQL** copy of the data up to date, including inserts, updates and deletes.

```
Oracle RAC ──XStream──► Connector ──► Kafka racdb.*ORDERMGMT.* ──► cdc-consumer ──► PostgreSQL
                                                                     │
                                                         cdc_current (latest state per row)
                                                         cdc_events  (full change history)
```

It's intentionally small (about 200 lines in [`consumer/cdc_to_postgres.py`](consumer/cdc_to_postgres.py)) so you can read all of it.

---

## What it teaches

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

## Run it

Prerequisite: the main cluster is running and the connector is producing to `racdb.*` topics.

```bash
# Set a password for the local PostgreSQL (docker/.env, see .env.example)
echo 'POSTGRES_PASSWORD=<choose-one>' >> docker/.env

./docker/scripts/start-downstream.sh
docker logs -f cdc-consumer        # "batch of N committed (applied=... skipped=...)"
```

On first start the consumer reads every CDC topic from the beginning (including snapshot records), then keeps up with live changes.

### Explore

```bash
docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql
```

[`sql/explore.sql`](sql/explore.sql) shows row counts per table, events by operation, the latest changes, **end-to-end lag** (Oracle commit time → landed in PostgreSQL), and failover marker runs.

---

## Demo: insert, update, delete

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

### Combine with the RAC failover lab

Keep the consumer running during [docs/RAC-FAILOVER-LAB.md](../docs/RAC-FAILOVER-LAB.md). Afterwards, the last query in `explore.sql` shows, per run, `distinct_rows` (should equal the rows inserted) and `events_received` (higher if Kafka delivered duplicates). Duplicates in Kafka still give exactly one row per key in the target.

---

## Metrics

The consumer exposes Prometheus metrics on port 8000 (`start-downstream.sh` registers it with Prometheus):

| Metric | Use |
|--------|-----|
| `cdc_consumer_end_to_end_latency_seconds` (histogram) | Oracle change → committed in PostgreSQL; p50/p95/p99 on the Operations dashboard |
| `cdc_consumer_events_total{table,op}` | Apply rate per table and operation |
| `cdc_consumer_last_source_event_timestamp_seconds` | Data freshness |
| `cdc_consumer_last_commit_timestamp_seconds` | Liveness (alert `CDCDownstreamConsumerStuck`) |
| `cdc_consumer_records_skipped_total{reason}` | Tombstones and undecodable records |

See [monitoring/docs/OPERATIONAL-MONITORING.md](../monitoring/docs/OPERATIONAL-MONITORING.md#o3-latency-per-hop-and-end-to-end).

## Things to know before reusing this

- **Oracle `NUMBER` columns** show up as base64 strings (for example `"A+g="`) because the connector's default `decimal.handling.mode` is `precise` and schemas are disabled in the JSON converter. For readable values, set `"decimal.handling.mode": "string"` (or `double`) in the connector config (check the connector docs for your version), or use Avro/JSON Schema with Schema Registry so consumers get the type information.
- **Dates** arrive as epoch milliseconds (`TRANSFER_DATE: 1773641419000`).
- **Tables without a primary key** have no Kafka key; they're recorded in `cdc_events` only.
- **This is a teaching consumer.** For production, prefer a managed sink, for example the **JDBC Sink connector** with `insert.mode=upsert`, `pk.mode=record_key` and `delete.enabled=true`, which does the same thing with typed columns. Or use a stream processor (Kafka Streams, Flink) when you need transformations or joins. The correctness rules above still apply: idempotent writes, SCN ordering, commit after write.

## Stop / clean up

```bash
docker compose -f docker/docker-compose.yml -f docker/docker-compose.downstream.yml stop postgres cdc-consumer
# Remove containers and data
docker compose -f docker/docker-compose.yml -f docker/docker-compose.downstream.yml rm -sf postgres cdc-consumer
docker volume rm docker_postgres-data

# To rebuild from scratch, also reset the consumer group (offsets live in Kafka, not PostgreSQL)
docker exec kafka1 kafka-consumer-groups --bootstrap-server kafka1:29092 \
  --group cdc-to-postgres --reset-offsets --to-earliest --all-topics --execute
```
