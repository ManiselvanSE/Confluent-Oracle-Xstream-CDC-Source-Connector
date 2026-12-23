# Operational Monitoring: Throughput, Latency, Failover and Alerting

This guide turns the monitoring stack into an **operations view of the CDC pipeline**. It answers the questions operations teams and customers ask most:

- Is CDC flowing right now?
- How much data is going through, and where is the bottleneck?
- How far behind Oracle are we, end to end?
- Did RAC fail over, and did CDC follow?
- What should I do when an alert fires?

How the layer is built (JMX exporters, Kafka Exporter, Oracle exporter, Prometheus, Grafana provisioning) is described in [monitoring/README.md](../README.md).

![Operations dashboard during a RAC failover (full)](../../screenshots/grafana-cdc-operations-failover.png)

*Real data from the reference deployment (2-node RAC, 19.33): unplanned abort of the instance running XStream (scenario B), with the critical-alert band, owner instance 2 → 1, open instances 2 → 1 → 2, and the capture/connector catch-up after recovery. Times in IST (UTC+5:30). The load test and scenarios A, C, D: [grafana-cdc-operations-load-and-failovers.png](../../screenshots/grafana-cdc-operations-load-and-failovers.png).*

---

## 1. What gets measured, hop by hop

```
Oracle RAC              Kafka Connect             Kafka                  Target
capture -> outbound ==> XStream source task ==> racdb.* topics ==> cdc-consumer -> PostgreSQL
     |                        |                       |                    |
oracle-exporter          JMX exporter            kafka-exporter      consumer /metrics
- owner instance         - task state            - offsets/rates     - e2e latency p50/95/99
- capture/outbound state - poll/write rates      - consumer lag      - freshness
- capture/send latency   - record errors         - broker count      - apply rate
- streams pool           - offset commits        - under-replicated
```

| Source | Metrics prefix | How to enable |
|--------|----------------|---------------|
| **Oracle exporter** (optional) | `oracledb_rac_*`, `oracledb_xstream_*`, `oracledb_streams_pool_*` | [Section 3.1](#31-oracle-exporter-xstream-and-rac-metrics) |
| **Kafka Connect JMX** | `kafka_connect_worker_*`, `kafka_connect_source_task_metrics_*`, `kafka_connect_task_error_*`, `kafka_connect_connector_task_*` | Included in the monitoring stack |
| **Kafka Exporter** | `kafka_topic_partition_*`, `kafka_consumergroup_lag`, `kafka_brokers` | Included in the monitoring stack |
| **Downstream consumer** (optional) | `cdc_consumer_*` | `./docker/scripts/start-downstream.sh` |
| **Recording rules** | `cdc:*` | [`alerts/cdc-recording-rules.yml`](../prometheus/alerts/cdc-recording-rules.yml): per-hop throughput/latency used by the dashboard and alerts |

---

## 2. Observability use cases

### O1. Pipeline health at a glance

**Question:** *Is CDC flowing right now? If not, which layer is broken?*

The top row of the **Oracle XStream CDC - Operations** dashboard shows one stat per layer:

| Panel | Query | Healthy |
|-------|-------|---------|
| Tasks running | `sum(cdc:connector_tasks_running)` | ≥ 1 |
| Tasks failed | `sum(cdc:connector_tasks_failed)` | 0 |
| Kafka brokers | `kafka_brokers` | 3 |
| RAC instances | `cdc:rac_open_instances` | number of RAC nodes |
| XStream instance | `cdc:xstream_owner_instance` | stable (a change means failover) |
| Capture / Connector | `sum(oracledb_xstream_capture_up)`, `sum(oracledb_xstream_outbound_attached)` | 1 / 1 |
| Alerts firing | `count(ALERTS{alertstate="firing"})` | 0 |

Red panels tell you which layer to look at first: Oracle, connector, Kafka or target.

### O2. Throughput per hop and bottleneck finding

**Question:** *How many changes per second are we processing, and where does the flow slow down?*

The panel **Changes per second through each hop** plots the same flow at five points:

| Hop | Recording rule | Raw metric |
|-----|----------------|------------|
| 0 Redo changes scanned (all tables) | `cdc:oracle_capture_rate:1m` | `rate(oracledb_xstream_capture_total_messages_captured[2m])` |
| 1 Oracle capture (changes for the connector) | `cdc:oracle_enqueue_rate:1m` | `rate(oracledb_xstream_capture_total_messages_enqueued[2m])` |
| 2 Outbound → connector | `cdc:oracle_outbound_send_rate:1m` | `rate(oracledb_xstream_outbound_total_messages_sent[2m])` |
| 3 Connector poll / write | `cdc:connector_poll_rate`, `cdc:connector_write_rate` | `kafka_connect_source_task_metrics_source_record_{poll,write}_rate` |
| 4 Kafka CDC topics | `cdc:kafka_cdc_messages_in:rate1m` | `rate(kafka_topic_partition_current_offset{topic=~"racdb\\..*"}[1m])` |
| 5 Applied to target | `cdc:downstream_apply_rate:1m` (Python consumer) / `cdc:jdbc_sink_write_rate` (JDBC sink) | `rate(cdc_consumer_events_total[1m])` / `kafka_connect_sink_task_metrics_sink_record_send_rate` |

**How to read it:** under steady load the lines run close together. The first line that drops below the one before it is the bottleneck. For example, if capture is high and the connector is low, look at connector tuning ([PERFORMANCE-OPTIMIZATION.md](../../docs/PERFORMANCE-OPTIMIZATION.md)). Line 0 counts every redo change the capture process scans (all tables, so it's usually much higher); compare line 1, the changes enqueued for the connector, with the connector lines. Measured on the reference RAC: 38,210 scanned vs 747 enqueued after setup.

Capacity test: run `oracle-database/run-generate-heavy-cdc-load.sh 500000` and watch which hop reaches its ceiling first.

### O3. Latency: per hop and end to end

**Question:** *How long after a commit in Oracle does the change reach Kafka, and the target?*

| Latency | Recording rule | What it means |
|---------|----------------|---------------|
| **End-to-end p50/p95/p99** | `cdc:e2e_latency_seconds:p50/p95/p99` | Oracle change time (`source.ts_ms`) → committed in PostgreSQL. **This is the customer-facing SLO.** |
| Oracle capture latency | `cdc:oracle_capture_latency_seconds` | Age of the newest change mined from redo |
| Outbound send latency | `cdc:oracle_outbound_send_latency_seconds` | Age of the newest change handed to the connector |
| Connector behind source | `cdc:connector_behind_source_seconds` | Debezium-style `MilliSecondsBehindSource`. **Not exposed by connector 1.7.0** in the reference run (no `debezium.oracle` MBeans reach the exporter), so this line stays empty; use Oracle capture/send latency and end-to-end latency instead. Check newer versions with `curl -s localhost:9994/metrics \| grep debezium` |
| Target freshness | `cdc:downstream_freshness_seconds` | How old the newest applied change is |
| Backlog | `cdc:consumer_lag:sum` | Messages waiting in Kafka per consumer group |

Notes:
- **Clocks:** end-to-end latency compares the database clock with the VM clock. Keep both on NTP (OCI provides it by default).
- **Idle databases:** Oracle-side latency is "age of the last change", so it grows when nothing changes. Read it together with throughput (the latency alert only fires while capture is active). For a latency that's always fresh, add a heartbeat: a scheduler job that updates a small table in a captured schema every 10–30 s.
- Snapshot records (`op = r`) are excluded from end-to-end latency because they carry the snapshot time, not a change time.

Example SLO: *95% of changes land in the target within 30 seconds.* Alert `CDCEndToEndLatencyHigh` uses this.

### O4. RAC failover detection

**Question:** *Did a RAC instance fail, did XStream move, and did CDC recover?*

| Signal | Query | Meaning |
|--------|-------|---------|
| XStream owner instance | `cdc:xstream_owner_instance` | Changes value on failover or relocation |
| Failover event | `changes(cdc:xstream_owner_instance[10m]) > 0` | Alert `XStreamFailoverDetected`; also a red **annotation** on every dashboard graph |
| Instance loss | `cdc:rac_open_instances < max_over_time(cdc:rac_open_instances[6h])` | Alert `RACInstanceDown` |
| Capture / outbound placement | `oracledb_xstream_capture_up`, `oracledb_xstream_outbound_attached` (labels `inst_id`, `state`) | Table **Capture and outbound by instance** |
| Recovery | `cdc:oracle_capture_rate:1m` vs `cdc:connector_write_rate` | Panel **Oracle capture vs connector after a failover** |

**What a healthy failover looks like on the dashboard:**
1. Red annotation "XStream moved" appears; `XStream instance` changes (for example 1 → 2).
2. `RAC open instances` drops (for an instance or node failure; not for a planned relocation).
3. Capture and connector throughput dip to zero, then capture recovers on the new instance.
4. The connector reconnects through SCAN and its throughput recovers. `Connector` returns to YES.
5. End-to-end latency spikes briefly, then returns to normal as the backlog drains.

This is what a **planned** relocation looked like in the reference run (fully automatic). After an **unplanned** instance crash, steps 3–4 did not happen on their own: capture stayed down and the connector task FAILED until an operator followed the [`XStreamCaptureNotRunning`](#xstreamcapturenotrunning) runbook (start apply, move queue ownership, restart the task). If step 4 doesn't happen within a few minutes, `XStreamOutboundNotAttached`, `XStreamCaptureNotRunning` or `CDCConnectorTaskFailed` fires. Prove all of this with the scenarios in [RAC-FAILOVER-LAB.md](../../docs/RAC-FAILOVER-LAB.md).

### O5. Connector failure and stall detection

**Question:** *Is the connector broken, or silently stuck?*

| Failure mode | Detected by |
|--------------|-------------|
| Task crashed (FAILED) | `CDCConnectorTaskFailed`: `kafka_connect_worker_connector_task_count{state="failed"}` |
| Nothing running (not deployed, paused) | `CDCConnectorNotRunning` |
| **Silent stall:** Oracle enqueues changes, connector writes nothing | `CDCConnectorStalled`: `cdc:oracle_enqueue_rate:1m > 1` (ignores the small background trickle of internal changes) and connector write rate = 0 for 5m |
| Bad records | `CDCConnectorRecordErrors`: `increase(kafka_connect_task_error_total_record_errors[5m])` |
| Offset commits failing (more replay after restart) | `CDCConnectorOffsetCommitFailing` |
| Connector detached from Oracle | `XStreamOutboundNotAttached` (Oracle side) |

Silent stalls are the most dangerous failure because the task still reports RUNNING. Comparing the Oracle side with the connector side is what catches them.

### O6. Kafka durability

| Signal | Alert |
|--------|-------|
| Broker count < 3 | `KafkaBrokerCountLow` |
| Under-replicated partitions | `KafkaUnderReplicatedPartitions` |
| Broker JVM down / CPU / heap | `KafkaBrokerDown`, `KafkaBrokerHighCPU`, `KafkaBrokerHighMemory` (existing [`kafka-alerts.yml`](../prometheus/alerts/kafka-alerts.yml)) |

### O7. Capacity and saturation

| Resource | Where |
|----------|-------|
| Streams pool memory per RAC instance | `oracledb_streams_pool_used_bytes` (panel **Streams pool used per instance**) |
| Connector poll batch time | `kafka_connect_source_task_metrics_poll_batch_{avg,max}_time_ms` |
| Connect / broker JVM heap and CPU | Kafka Overview dashboard |
| Consumer lag trend | `CDCConsumerLagGrowing` |

### O8. Alerting and runbooks

All alerts carry `severity` (critical/warning), `layer` (oracle, connector, kafka, end-to-end, downstream) and a `runbook` link to the [runbook below](#alert-runbook). Use `layer` to route alerts to the right team (DBA, platform, application).

To send notifications, add an Alertmanager and point `alerting.alertmanagers` in [`prometheus.yml`](../prometheus/prometheus.yml) at it. Then route by `severity`/`layer` to Slack, PagerDuty, email or OCI Notifications.

---

## 3. Setup

### 3.1 Oracle exporter (XStream and RAC metrics)

Needed for O1 (Oracle stats), O2 hops 1–2, O3 Oracle latency, O4 and O7 streams pool.

1. Create a read-only monitoring user (CDB root, as SYSDBA):
   ```bash
   sqlplus sys/'<pwd>'@//racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service> as sysdba @oracle-database/19-create-monitoring-user.sql
   ```
2. Set these in `docker/.env`:
   ```bash
   ORACLE_MONITOR_PASSWORD=<password from step 1>
   ORACLE_MONITOR_CONNECT_STRING=racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service>
   ```
3. Start it (registers the scrape target and reloads Prometheus):
   ```bash
   ./docker/scripts/start-oracle-exporter.sh
   curl -s http://localhost:9161/metrics | grep -E '^oracledb_(xstream|rac)'
   ```

The queries are in [`monitoring/oracle-exporter/xstream-metrics.toml`](../oracle-exporter/xstream-metrics.toml). They read `gv$instance`, `gv$xstream_capture`, `gv$xstream_outbound_server`, `dba_queue_tables` and `gv$sgastat` every 30 s.

> The exporter image is Oracle's official [Oracle Database Observability Exporter](https://github.com/oracle/oracle-db-appdev-monitoring). Check the registry for the current 1.x tag (`ORACLE_EXPORTER_VERSION` in `docker/.env`). Its default database metrics (sessions, wait classes, tablespaces) are exported too.

### 3.2 Connect metrics

Already part of the monitoring stack. [`jmx/kafka-connect.yml`](../jmx/kafka-connect.yml) now also exports task state counts, task errors, offset commit health, poll batch times, and (if present) Debezium streaming metrics. Restart Connect after changing it: `docker restart connect`.

### 3.3 End-to-end latency (downstream consumer)

`./docker/scripts/start-downstream.sh` starts the consumer and registers it with Prometheus. See [downstream/README.md](../../downstream/README.md).

### 3.4 Dashboard and rules

- Dashboard: **Oracle XStream CDC - Operations** (`uid: cdc-operations`), auto-provisioned from [`grafana/dashboards/cdc-operations.json`](../grafana/dashboards/cdc-operations.json). Rows: health → throughput → latency → RAC/failover → errors/durability.
- Rules: [`cdc-recording-rules.yml`](../prometheus/alerts/cdc-recording-rules.yml), [`cdc-pipeline-alerts.yml`](../prometheus/alerts/cdc-pipeline-alerts.yml). Reload after edits: `curl -X POST http://localhost:9090/-/reload`.
- Unit tests for the alerts (failover, instance loss, stall, failed task):
  ```bash
  docker run --rm -v "$PWD/monitoring/prometheus:/etc/prometheus:ro" --entrypoint promtool \
    prom/prometheus:v2.47.0 test rules /etc/prometheus/tests/cdc-alerts.test.yml
  ```

Panels for optional components show **No data / n/a** until the component is enabled. End-to-end latency comes from the Python consumer, so it stays empty in Avro mode.

**Grafana version:** use 10.4.x (the compose file pins 10.4.19). Grafana 10.2.0 fails to set permissions on provisioned dashboards, so users with the Viewer role get *403*. If you upgrade an existing install, recreate the `grafana-data` volume (or re-provision the dashboards) so the permissions are written correctly.

**Oracle exporter noise:** the exporter's built-in default metrics (sessions, tablespace, alert log, ...) log occasional errors with the read-only monitoring user. The lab's XStream/RAC metrics are unaffected; ignore those lines or trim the default metrics file.

---

## Alert runbook

| Alert | Severity | Layer |
|-------|----------|-------|
| [CDCConnectorTaskFailed](#cdcconnectortaskfailed) | critical | connector |
| [CDCConnectorNotRunning](#cdcconnectornotrunning) | critical | connector |
| [CDCConnectorStalled](#cdcconnectorstalled) | critical | connector |
| [CDCConnectorRecordErrors](#cdcconnectorrecorderrors) | warning | connector |
| [CDCConnectorOffsetCommitFailing](#cdcconnectoroffsetcommitfailing) | warning | connector |
| [OracleExporterDown](#oracleexporterdown) | warning | oracle |
| [XStreamFailoverDetected](#xstreamfailoverdetected) | warning | oracle |
| [RACInstanceDown](#racinstancedown) | critical | oracle |
| [XStreamCaptureNotRunning](#xstreamcapturenotrunning) | critical | oracle |
| [XStreamComponentDisabled](#xstreamcomponentdisabled) | critical | oracle |
| [XStreamOutboundNotAttached](#xstreamoutboundnotattached) | critical | oracle |
| [XStreamCaptureLatencyHigh](#xstreamcapturelatencyhigh) | warning | oracle |
| [CDCEndToEndLatencyHigh](#cdcendtoendlatencyhigh) | warning | end-to-end |
| [CDCConsumerLagGrowing](#cdcconsumerlaggrowing) | warning | downstream |
| [CDCDownstreamConsumerStuck](#cdcdownstreamconsumerstuck) | critical | downstream |
| [KafkaBrokerCountLow](#kafkabrokercountlow) | critical | kafka |
| [KafkaUnderReplicatedPartitions](#kafkaunderreplicatedpartitions) | warning | kafka |

### CDCConnectorTaskFailed
CDC has stopped for the connector. Changes are retained by XStream until it resumes.
```bash
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq '.tasks[] | {id, state, trace}'
curl -s -X POST "http://localhost:8083/connectors/oracle-xstream-rac-connector/restart?includeTasks=true&onlyFailed=true"
```
Common traces: ORA-12514 (service moving after failover, so wait and restart), ORA-01017/28000 (credentials or locked user), ORA-03113 (connection lost). See [TROUBLESHOOTING.md](../../troubleshooting/TROUBLESHOOTING.md).

### CDCConnectorNotRunning
Connect is up but no task runs. Check `curl -s localhost:8083/connectors`. If the connector is missing, redeploy with `./docker/scripts/deploy-connector.sh`. If it's paused, resume it with `curl -X PUT localhost:8083/connectors/oracle-xstream-rac-connector/resume`.

### CDCConnectorStalled
Oracle is capturing but the connector writes nothing, while the task may still report RUNNING.
1. Check `XStreamOutboundNotAttached`. If the connector is detached, restart the task.
2. `docker logs --since 15m connect | grep -iE 'xstream|ORA-|exception'`
3. Check whether captured changes are for tables outside `table.include.list` (which is expected and harmless): compare **CDC messages/sec by topic** with your workload.
4. Restart the task. If it stalls again, capture a thread dump (`docker exec connect jcmd 1 Thread.print`) for support.

### CDCConnectorRecordErrors
Records failed conversion or production. Find the table and error in `docker logs connect`. Typical causes are unsupported data types or messages larger than `max.request.size`.

### CDCConnectorOffsetCommitFailing
Usually Kafka is unavailable (see broker alerts). Until commits succeed, a restart redelivers more changes, so downstream consumers must be idempotent.

### OracleExporterDown
`docker logs oracle-exporter`. Check the monitoring user's password and lock status, SCAN reachability from the VM (`nc -zv <scan> 1521`), and that the connect string targets the **CDB** service.

### XStreamFailoverDetected
Informational, unless followed by other alerts. Confirm recovery on the dashboard (see [O4](#o4-rac-failover-detection)):
```bash
sqlplus ... as sysdba @oracle-database/17-rac-xstream-placement.sql
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq '.tasks[].state'
```
If it wasn't planned, check why the previous owner instance went down (`srvctl status database -db <db>`, alert log). After it recovers, decide whether to move XStream back (`DBMS_AQADM.ALTER_QUEUE_TABLE`, see the failover lab).

### RACInstanceDown
The cluster is running without spare capacity. `srvctl status database -db <db_unique_name>`; check the OCI Console → DB System → Nodes. Start the instance once it's safe: `srvctl start instance -db <db> -instance <inst>`. CDC should already have moved; verify with `17-rac-xstream-placement.sql`.

### XStreamCaptureNotRunning
Expected for up to a minute or two during a planned move. If it lasts longer (it did after an unplanned instance abort in the reference run):
1. `@oracle-database/09-check-and-start-xstream.sql` starts capture and apply if they are disabled.
2. Check `17-rac-xstream-placement.sql` section 2. If `OWNER_INSTANCE` still points at a **dead** instance, move ownership to a live one: `DBMS_AQADM.ALTER_QUEUE_TABLE(queue_table => '<owner>.<queue_table>', primary_instance => <live_inst>, secondary_instance => 0)`. Capture starts there within seconds.
3. Restart the connector task if it is FAILED (see `CDCConnectorTaskFailed`).
Also check `dba_capture.error_message` and the alert log.

### XStreamComponentDisabled
Capture or apply is DISABLED or ABORTED in the dictionary and won't restart on its own. After an unplanned instance abort the reference run found the outbound/apply `XOUT` DISABLED. Run `SELECT capture_name, status, error_number, error_message FROM dba_capture;`, fix the cause, then run `09-check-and-start-xstream.sql`.

### XStreamOutboundNotAttached
No connector session is attached to the outbound server. Check the connector status. After a failover, restart the task so it reconnects through SCAN to the new owner instance. Also verify that `database.service.name` matches `gv$services` (the service follows the queue owner).

### XStreamCaptureLatencyHigh
Capture is active but behind redo generation. Check for a redo burst (bulk loads), streams pool pressure (panel **Streams pool used per instance**), and archive log availability. Consider raising capture `parallelism` or `max_sga_size` (see `06-create-outbound-ordermgmt.sql`).

### CDCEndToEndLatencyHigh
Compare per-hop latency panels to find the slow hop: Oracle capture → connector → Kafka → consumer. A high connector poll batch time points at the source side; growing consumer lag points at the target side.

### CDCConsumerLagGrowing
The target is slower than the stream. Increase partitions and consumer instances, increase `BATCH_SIZE`, or tune the target database.

### CDCDownstreamConsumerStuck
`docker logs cdc-consumer`; check that PostgreSQL is up (`docker exec postgres pg_isready`). The consumer resumes from its last committed offset after a restart: `docker restart cdc-consumer`.

### KafkaBrokerCountLow
Kafka Exporter caches cluster metadata, so this can fire about a minute after `KafkaBrokerDown`. `docker ps -a | grep kafka`; `docker logs kafka<N>`; `docker start kafka<N>`. Leaders move to the remaining brokers; with RF=3 and `min.insync.replicas` ≤ 2, writes continue with one broker down.

### KafkaUnderReplicatedPartitions
Usually follows a broker restart and clears once replicas catch up. If it persists, check broker disk, network and logs. Run `kafka-topics --describe --under-replicated-partitions` to list affected topics.
