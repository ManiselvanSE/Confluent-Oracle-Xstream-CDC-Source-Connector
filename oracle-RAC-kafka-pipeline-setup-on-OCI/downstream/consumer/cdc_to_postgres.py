#!/usr/bin/env python3
"""Apply Oracle XStream CDC events from Kafka to PostgreSQL.

Teaching example of a correct CDC consumer:
  * cdc_events  - append-only change log (every insert/update/delete, with SCN)
  * cdc_current - current state of each source row, keyed by (table, primary key)

Correctness rules it demonstrates:
  * Idempotent: replaying the same Kafka records (at-least-once delivery after a
    failover/restart) produces the same result - events are keyed by
    topic/partition/offset and state upserts are keyed by primary key.
  * Ordered by SCN: an older change never overwrites a newer one.
  * Offsets are committed to Kafka only AFTER the PostgreSQL transaction commits,
    so a crash never skips data (it may re-apply it, which is safe - see above).

Operational metrics (Prometheus, port METRICS_PORT, default 8000):
  * cdc_consumer_end_to_end_latency_seconds  - Oracle change time -> committed in PostgreSQL
  * cdc_consumer_events_total{table,op}      - applied changes per table and operation
  * cdc_consumer_records_skipped_total{reason}
  * cdc_consumer_last_source_event_timestamp_seconds - data freshness
  * cdc_consumer_last_commit_timestamp_seconds       - consumer liveness

Generic on purpose: row data is stored as JSONB, so any table captured by the
connector lands without per-table DDL. A production sink would map columns/types
(for example with a JDBC sink connector) - see downstream/README.md.
"""
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone

log = logging.getLogger("cdc-to-postgres")

DDL = """
CREATE TABLE IF NOT EXISTS cdc_events (
    id              BIGSERIAL PRIMARY KEY,
    topic           TEXT        NOT NULL,
    kafka_partition INT         NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    source_table    TEXT        NOT NULL,
    op              CHAR(1)     NOT NULL,
    pk              JSONB,
    before          JSONB,
    after           JSONB,
    scn             NUMERIC,
    source_ts       TIMESTAMPTZ,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, kafka_partition, kafka_offset)
);
CREATE TABLE IF NOT EXISTS cdc_current (
    source_table TEXT        NOT NULL,
    pk           JSONB       NOT NULL,
    data         JSONB       NOT NULL,
    last_op      CHAR(1)     NOT NULL,
    scn          NUMERIC,
    source_ts    TIMESTAMPTZ,
    applied_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_table, pk)
);
CREATE INDEX IF NOT EXISTS cdc_events_table_scn ON cdc_events (source_table, scn);
"""

INSERT_EVENT = """
INSERT INTO cdc_events (topic, kafka_partition, kafka_offset, source_table, op, pk, before, after, scn, source_ts)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING
"""

UPSERT_CURRENT = """
INSERT INTO cdc_current (source_table, pk, data, last_op, scn, source_ts)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (source_table, pk) DO UPDATE
   SET data = EXCLUDED.data, last_op = EXCLUDED.last_op, scn = EXCLUDED.scn,
       source_ts = EXCLUDED.source_ts, applied_at = now()
 WHERE cdc_current.scn IS NULL OR EXCLUDED.scn IS NULL OR EXCLUDED.scn >= cdc_current.scn
"""

DELETE_CURRENT = """
DELETE FROM cdc_current
 WHERE source_table = %s AND pk = %s
   AND (scn IS NULL OR %s::numeric IS NULL OR scn <= %s::numeric)
"""


def decode(key_bytes, value_bytes):
    """Turn one Kafka record into a change dict, or None to skip it.

    Expects the connector's JSON output with schemas disabled:
      key   = {"<PK_COL>": value, ...}
      value = {"before": {...}|null, "after": {...}|null, "op": "c|u|d|r", "source": {...}}
    A null value is a tombstone (emitted after a delete for log compaction) and is skipped.
    """
    if value_bytes is None:
        return None
    value = json.loads(value_bytes)
    op = value.get("op")
    if op not in ("c", "r", "u", "d"):
        return None
    source = value.get("source") or {}
    table = ".".join(p for p in (source.get("db"), source.get("schema"), source.get("table")) if p)
    pk = json.loads(key_bytes) if key_bytes else None
    scn = source.get("scn")
    ts_ms = source.get("ts_ms")
    return {
        "table": table,
        "op": op,
        "pk": pk,
        "before": value.get("before"),
        "after": value.get("after"),
        "scn": int(scn) if scn not in (None, "") else None,
        "source_ts": datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc) if ts_ms else None,
    }


def apply_change(cur, topic, partition, offset, ch, Jsonb):
    pk = Jsonb(ch["pk"]) if ch["pk"] is not None else None
    cur.execute(INSERT_EVENT, (topic, partition, offset, ch["table"], ch["op"], pk,
                               Jsonb(ch["before"]) if ch["before"] is not None else None,
                               Jsonb(ch["after"]) if ch["after"] is not None else None,
                               ch["scn"], ch["source_ts"]))
    if ch["pk"] is None:
        # Table without a primary key: keep it in the change log only.
        return
    if ch["op"] == "d":
        cur.execute(DELETE_CURRENT, (ch["table"], pk, ch["scn"], ch["scn"]))
    elif ch["after"] is not None:
        cur.execute(UPSERT_CURRENT, (ch["table"], pk, Jsonb(ch["after"]), ch["op"], ch["scn"], ch["source_ts"]))


def connect_postgres(dsn, psycopg):
    for attempt in range(1, 31):
        try:
            return psycopg.connect(dsn)
        except psycopg.OperationalError as e:
            log.info("waiting for PostgreSQL (%s/30): %s", attempt, e)
            time.sleep(2)
    raise SystemExit("PostgreSQL not reachable")


def main():
    import psycopg
    from psycopg.types.json import Jsonb
    from confluent_kafka import Consumer, KafkaError, KafkaException
    from prometheus_client import Counter, Gauge, Histogram, start_http_server

    latency = Histogram(
        "cdc_consumer_end_to_end_latency_seconds",
        "Seconds from the change in Oracle (source.ts_ms) to its commit in PostgreSQL. Snapshot records excluded.",
        ["table"], buckets=(0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1800))
    events = Counter("cdc_consumer_events", "CDC changes applied to PostgreSQL.", ["table", "op"])
    skipped_c = Counter("cdc_consumer_records_skipped", "Kafka records not applied.", ["reason"])
    batch_seconds = Histogram("cdc_consumer_batch_duration_seconds", "Time to apply and commit one batch.")
    last_source_ts = Gauge("cdc_consumer_last_source_event_timestamp_seconds",
                           "Oracle change time of the newest applied (non-snapshot) change.")
    last_commit_ts = Gauge("cdc_consumer_last_commit_timestamp_seconds", "Unix time of the last committed batch.")
    start_http_server(int(os.getenv("METRICS_PORT", "8000")))

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    pattern = os.getenv("TOPIC_PATTERN", r"^racdb\..*ORDERMGMT\..*")
    batch_size = int(os.getenv("BATCH_SIZE", "500"))

    pg = connect_postgres(os.environ["PG_DSN"], psycopg)
    with pg.cursor() as cur:
        cur.execute(DDL)
    pg.commit()

    consumer = Consumer({
        "bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS", "kafka1:29092,kafka2:29092,kafka3:29092"),
        "group.id": os.getenv("GROUP_ID", "cdc-to-postgres"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,          # commit only after PostgreSQL commits
        "topic.metadata.refresh.interval.ms": 30000,  # pick up new CDC topics
    })
    consumer.subscribe([pattern])
    log.info("subscribed to %s", pattern)

    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    applied = skipped = 0
    newest_source = 0.0
    try:
        while running:
            msgs = consumer.consume(num_messages=batch_size, timeout=1.0)
            if not msgs:
                continue
            records = 0
            batch_start = time.monotonic()
            landed = []   # (table, op, source_ts) observed after commit
            with pg.cursor() as cur:
                for m in msgs:
                    if m.error():
                        # No CDC topic yet (fresh setup) or end of partition: not fatal, keep polling.
                        if m.error().code() in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF):
                            log.warning("%s", m.error().str())
                            continue
                        raise KafkaException(m.error())
                    records += 1
                    try:
                        ch = decode(m.key(), m.value())
                    except (ValueError, TypeError) as e:
                        log.warning("skipping undecodable record %s[%s]@%s: %s", m.topic(), m.partition(), m.offset(), e)
                        skipped += 1
                        skipped_c.labels("undecodable").inc()
                        continue
                    if ch is None:
                        skipped += 1
                        skipped_c.labels("tombstone_or_unsupported").inc()
                        continue
                    apply_change(cur, m.topic(), m.partition(), m.offset(), ch, Jsonb)
                    applied += 1
                    landed.append((ch["table"], ch["op"], ch["source_ts"]))
            if not records:
                continue
            pg.commit()
            consumer.commit(asynchronous=False)
            now = time.time()
            for table, op, source_ts in landed:
                events.labels(table, op).inc()
                if op != "r" and source_ts is not None:   # snapshot rows carry old timestamps
                    latency.labels(table).observe(max(0.0, now - source_ts.timestamp()))
                    newest_source = max(newest_source, source_ts.timestamp())
                    last_source_ts.set(newest_source)
            last_commit_ts.set(now)
            batch_seconds.observe(time.monotonic() - batch_start)
            log.info("batch of %d committed (applied=%d skipped=%d)", records, applied, skipped)
    finally:
        consumer.close()
        pg.close()


if __name__ == "__main__":
    sys.exit(main())
