-- Explore the CDC target in PostgreSQL
--   docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql

\echo '=== Rows per source table: current state vs change log ==='
SELECT c.source_table, c.current_rows, e.change_events
FROM  (SELECT source_table, count(*) current_rows FROM cdc_current GROUP BY 1) c
FULL JOIN (SELECT source_table, count(*) change_events FROM cdc_events GROUP BY 1) e USING (source_table)
ORDER BY 1;

\echo '=== Change events by operation (r=snapshot, c=insert, u=update, d=delete) ==='
SELECT source_table, op, count(*) FROM cdc_events GROUP BY 1, 2 ORDER BY 1, 2;

\echo '=== Latest 10 changes ==='
SELECT received_at, source_table, op, pk, scn
FROM cdc_events ORDER BY id DESC LIMIT 10;

\echo '=== Replication lag: Oracle commit time -> landed in PostgreSQL (last 5 minutes) ==='
SELECT round(avg(extract(epoch FROM received_at - source_ts))::numeric, 2) AS avg_lag_s,
       round(max(extract(epoch FROM received_at - source_ts))::numeric, 2) AS max_lag_s,
       count(*) AS events
FROM cdc_events
WHERE received_at > now() - interval '5 minutes' AND op IN ('c','u','d');

\echo '=== Failover marker runs: distinct rows in current state vs events received (duplicates absorbed) ==='
SELECT split_part(pk->>'UNIQUE_SEQ_NUMBER', '-', 2) AS run_id,
       count(DISTINCT pk) AS distinct_rows,
       count(*)           AS events_received
FROM cdc_events
WHERE pk->>'UNIQUE_SEQ_NUMBER' LIKE 'FO-%'
GROUP BY 1 ORDER BY 1;
