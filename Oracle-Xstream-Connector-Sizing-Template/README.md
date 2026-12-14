# Oracle XStream CDC Source Connector – Sizing Template

An Excel workbook that estimates, for each Oracle database, how many Oracle XStream CDC Source
connectors (and XStream outbound servers) you need, what Streams pool size to set, and whether the
redo logs and snapshot need attention.

**Download:** [`Oracle_XStream_CDC_Sizing_Tool_Template.xlsx`](Oracle_XStream_CDC_Sizing_Tool_Template.xlsx)

## What's in the workbook

| Sheet | What it is |
|-------|-----------|
| **Instructions** | How to use the tool, colour legend, sizing method, sources |
| **Inputs** | One row per Oracle database. This is the only sheet you fill in |
| **Sizing** | Per-database result: connectors, outbound servers, Streams pool, redo-log and snapshot checks, recommendation |
| **Summary** | Totals across all databases, with a Prod / Non-Prod split and a count of items that need attention |
| **Assumptions** | Sizing parameters and Streams pool tiers, with the basis for each value |

The workbook ships with 23 sample databases (DB01–DB23) so you can see how it works. Before you
enter your own data, select `Inputs!A8:V107` and press **Delete**. The dropdowns and formatting stay.

## How to use it

1. Open **Inputs** and enter the customer name and preparer (cells `B4:B5`).
2. Clear the sample rows (see above).
3. Add one row per database. Strong yellow columns are required; pale yellow columns are optional.
4. If peak-hour redo isn't known yet, leave it blank. The database is sized at 1 connector and
   marked **Provisional** until your DBA supplies it.
5. Read the results on **Sizing** and **Summary**. You don't edit these sheets.
6. Change **Assumptions** only on guidance from Confluent. Everything recalculates automatically.

## Data to collect from your DBAs

**Required, per database:** database name, Oracle version, environment (Prod / Non-Prod),
deployment (e.g. RAC or single instance), number of tables to capture, average daily redo
(GB/day), peak-hour redo (GB/hour), SGA size (MB), current Streams pool size (MB).

**Optional:** % of redo from captured tables, peak changes/sec on captured tables, whether a
snapshot is required and its size, LOB / XMLType columns, maximum snapshot duration, batch window,
redo log size, average and peak log switches per hour, average and maximum columns per CDC table,
notes.

Example queries for redo volume and log switches (run as a DBA):

```sql
-- Redo generated per hour, last 7 days (GB)
SELECT TRUNC(first_time, 'HH24') AS hour,
       ROUND(SUM(blocks * block_size) / 1024 / 1024 / 1024, 2) AS redo_gb
FROM   v$archived_log
WHERE  first_time > SYSDATE - 7 AND dest_id = 1
GROUP  BY TRUNC(first_time, 'HH24')
ORDER  BY redo_gb DESC;

-- Log switches per hour, last 7 days
SELECT TRUNC(first_time, 'HH24') AS hour, COUNT(*) AS switches
FROM   v$log_history
WHERE  first_time > SYSDATE - 7
GROUP  BY TRUNC(first_time, 'HH24')
ORDER  BY switches DESC;

-- Current redo log size and Streams pool
SELECT group#, thread#, bytes / 1024 / 1024 AS size_mb FROM v$log;
SELECT component, current_size / 1024 / 1024 AS size_mb
FROM   v$sga_dynamic_components WHERE component = 'streams pool';
```

## How the sizing works

- **Throughput:** peak redo (MB/s) = peak-hour redo (GB/h) × 1,000 / 3,600. Required throughput
  adds a 30% headroom.
- **Connectors:** required throughput ÷ maximum design throughput per connector, rounded up, with a
  minimum of 1. You can also set a maximum number of tables per connector; the higher result wins.
- **Streams pool:** a target is picked from a tier table based on peak redo and whether the database
  has LOB / XMLType columns. The recommendation is the larger of the target and the current pool.
  The pool must also exceed the total `MAX_SGA` of the capture process and outbound servers.
- **Redo logs:** databases whose peak log switches per hour exceed the threshold are flagged, with
  an indicative minimum redo log size.
- **Snapshot:** snapshot sizes measured on compressed stores (e.g. Snowflake) are converted to an
  Oracle-side low / high estimate.

Not covered: Confluent Cloud pricing, Kafka cluster sizing, network bandwidth, and downstream-capture
or cascading topologies.

## Important

The results are estimates. Per-connector throughput and the Streams pool tiers are working
assumptions, not published Confluent limits. Validate them in a proof of concept with your
Confluent account team before you commit to a design.

Reference: [Oracle Database prerequisites for the Oracle XStream CDC Source connector](https://docs.confluent.io/cloud/current/connectors/cc-oracle-xstream-cdc-source/prereqs-validation.html)
