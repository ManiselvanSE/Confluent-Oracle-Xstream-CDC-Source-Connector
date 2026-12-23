# Observability Layer: Setup from Scratch

How the lab's monitoring is built: how each metric is collected (JMX exporters, Kafka Exporter, the Oracle exporter, consumer metrics), how Prometheus scrapes and evaluates them, and how Grafana is provisioned. It ends with a step-by-step setup, a verification checklist and the pitfalls found on the reference RAC.

- **Using** the dashboards and alerts (what to watch, runbooks): [docs/OPERATIONAL-MONITORING.md](docs/OPERATIONAL-MONITORING.md)
- **This page:** building and wiring the layer itself

Everything here was deployed and checked on the [reference deployment](../docs/REFERENCE-DEPLOYMENT.md) (2-node RAC 19c on OCI).

---

## Contents

1. [End-to-end coverage](#1-end-to-end-coverage)
2. [Architecture](#2-architecture)
3. [Components and versions](#3-components-and-versions)
4. [How metrics are collected](#4-how-metrics-are-collected)
5. [Prometheus](#5-prometheus)
6. [Grafana](#6-grafana)
7. [Step-by-step setup](#7-step-by-step-setup)
8. [Verification checklist](#8-verification-checklist)
9. [Ports](#9-ports)
10. [Pitfalls found on the reference RAC](#10-pitfalls-found-on-the-reference-rac)
11. [Extending: add a metric, panel or alert](#11-extending-add-a-metric-panel-or-alert)
12. [Not covered](#12-not-covered)

---

## 1. End-to-end coverage

| Hop | What is measured | Collected by | Key metrics |
|-----|------------------|--------------|-------------|
| **Oracle RAC** | Open instances, where XStream runs, capture/outbound state, capture and send latency, streams pool | Oracle Database Observability Exporter + custom SQL ([`oracle-exporter/xstream-metrics.toml`](oracle-exporter/xstream-metrics.toml)) | `oracledb_rac_open_instances`, `oracledb_xstream_queue_owner_instance`, `oracledb_xstream_capture_*`, `oracledb_xstream_outbound_*`, `oracledb_streams_pool_used_bytes` |
| **XStream source connector** | Task state, poll/write rates, poll batch time, record errors, offset commits | JMX exporter agent in Kafka Connect ([`jmx/kafka-connect.yml`](jmx/kafka-connect.yml)) | `kafka_connect_worker_connector_task_count`, `kafka_connect_source_task_metrics_*`, `kafka_connect_task_error_*`, `kafka_connect_connector_task_*` |
| **Kafka brokers** | Broker JVM, request/topic metrics | JMX exporter agent in each broker ([`jmx/kafka-broker.yml`](jmx/kafka-broker.yml)) | `kafka_server_*`, `jvm_*` |
| **Kafka cluster** | Brokers in cluster, topic offsets (throughput), consumer lag, under-replicated partitions | Kafka Exporter | `kafka_brokers`, `kafka_topic_partition_current_offset`, `kafka_consumergroup_lag`, `kafka_topic_partition_under_replicated_partition` |
| **Schema Registry** | JVM health | JMX exporter agent ([`jmx/schema-registry.yml`](jmx/schema-registry.yml)) | `jvm_*` |
| **JDBC sink connector** (Avro mode) | Sink read/send rate, put batch time | JMX exporter in Connect (sink-task rules) | `kafka_connect_sink_task_metrics_*` |
| **Python consumer** (JSON mode) | Apply rate, **end-to-end latency** (Oracle change time → PostgreSQL commit), freshness, liveness | `prometheus_client` in [`cdc_to_postgres.py`](../downstream/consumer/cdc_to_postgres.py) | `cdc_consumer_end_to_end_latency_seconds`, `cdc_consumer_events_total`, `cdc_consumer_last_*` |
| **Whole pipeline** | Per-hop throughput, latency, health, failover | 21 recording rules (`cdc:*`), 26 alerts | see [OPERATIONAL-MONITORING.md](docs/OPERATIONAL-MONITORING.md) |

Gaps (VM host, PostgreSQL itself, logs, notifications) are listed in [section 12](#12-not-covered).

---

## 2. Architecture

```
 Oracle RAC (2 nodes)                     Connector VM (Docker, one compose project)
 ┌──────────────────┐   SQL every 30 s   ┌───────────────────────────────────────────────────────────────┐
 │ gv$ / dba_ views │◄───────────────────│ oracle-exporter :9161   (read-only user c##cdc_monitor)        │
 └──────────────────┘                    │                                                               │
                                         │ kafka1/2/3  JMX agent :9990 ─┐                                 │
                                         │ connect     JMX agent :9991 ─┤                                 │
                                         │ schema-reg  JMX agent :9992 ─┤      scrape every 15–30 s        │
                                         │ kafka-exporter      :9308 ───┼──────────► Prometheus :9090      │
                                         │ cdc-consumer        :8000 ───┤            ├ 21 recording rules │
                                         │ oracle-exporter     :9161 ───┘            └ 26 alerts          │
                                         │                                                 │              │
                                         │                                   Grafana :3000 ◄┘ (provisioned │
                                         │                                   datasource + 2 dashboards)   │
                                         └───────────────────────────────────────────────────────────────┘
                                 Admin workstation ──SSH tunnel──► Grafana / Prometheus (not exposed publicly)
```

All exporters are scraped over the compose network by service name (`kafka1:9990`, `connect:9991`, ...), so nothing needs to be opened in OCI security lists.

---

## 3. Components and versions

| Component | Version (validated) | Defined in | Notes |
|-----------|--------------------|-----------|-------|
| Prometheus JMX exporter (Java agent) | 0.20.0 | `docker/Dockerfile.kafka-jmx`, `Dockerfile.schema-registry-jmx`, `Dockerfile.connect` (`ARG JMX_VERSION`) | Downloaded from Maven Central at image build |
| Kafka Exporter | 1.12.0 (`danielqsj/kafka-exporter:latest` at test time) | `docker/docker-compose.monitoring.yml` | Pin a tag for repeatable builds |
| Prometheus | 2.47.0 | `docker-compose.monitoring.yml` | Lifecycle API on (`--web.enable-lifecycle`) for reloads |
| Grafana | 10.4.19 | `docker-compose.monitoring.yml` | Don't use 10.2.0 (Viewers get 403 on provisioned dashboards) |
| Oracle Database Observability Exporter | 1.5.1 | `docker/docker-compose.oracle-exporter.yml` | Optional; `container-registry.oracle.com/database/observability-exporter` |
| `prometheus_client` (Python) | 0.21.0 | `downstream/consumer/requirements.txt` | Optional; in the Python consumer |

---

## 4. How metrics are collected

### 4.1 JMX exporter (brokers, Connect, Schema Registry)

The JVM components expose metrics through JMX. The [Prometheus JMX exporter](https://github.com/prometheus/jmx_exporter) runs as a **Java agent inside each JVM** and serves them over HTTP in Prometheus format.

**1. Agent in the image.** Each JMX-enabled image downloads the agent jar at build time:

```dockerfile
# docker/Dockerfile.kafka-jmx (same pattern in Dockerfile.schema-registry-jmx and Dockerfile.connect)
FROM confluentinc/cp-kafka:7.9.0
USER root
ARG JMX_VERSION=0.20.0
RUN mkdir -p /opt/jmx-exporter && \
    curl -sL -o /opt/jmx-exporter/jmx_prometheus_javaagent.jar \
    "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_VERSION}/jmx_prometheus_javaagent-${JMX_VERSION}.jar" && \
    chown -R appuser:appuser /opt/jmx-exporter
USER appuser
```

**2. Agent attached to the server process.** The agent is enabled with `-javaagent:<jar>=<port>:<config>`. In `docker-compose.monitoring.yml` the brokers and Schema Registry set it **only for the server process**, by exporting it in the container command:

```yaml
kafka1:
  image: kafka-jmx:7.9.0
  command: ["bash", "-c", "export KAFKA_OPTS='-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=9990:/opt/jmx-exporter/kafka-broker.yml'; exec /etc/confluent/docker/run"]
  volumes:
    - ../monitoring/jmx/kafka-broker.yml:/opt/jmx-exporter/kafka-broker.yml:ro
```

> ⚠️ **Don't put the agent in `environment: KAFKA_OPTS`** for brokers. Every Kafka CLI in the container (the healthcheck, `docker exec kafka1 kafka-topics …`) inherits it, tries to open the same port and crashes. On the reference run this made brokers unhealthy and killed kafka1 at startup.
>
> **Connect** still sets the agent (plus its 4 GB heap and G1 settings) in `environment: KAFKA_OPTS`. That's fine because the lab never runs Kafka CLIs inside the `connect` container. Run them in `kafka1` instead.

**3. Rule files: which MBeans become which metrics.** Each component mounts a YAML config. The important parts of [`jmx/kafka-connect.yml`](jmx/kafka-connect.yml):

```yaml
lowercaseOutputName: true          # metric names are lowercased (e.g. jvm_os_processcpuload)
lowercaseOutputLabelNames: true
whitelistObjectNames:              # only these MBean domains are read
  - "kafka.connect:*"
  - "java.lang:*"
rules:
  # task state per connector -> alerts on FAILED tasks
  - pattern: kafka.connect<type=connect-worker-metrics, connector=(.+)><>connector-(running|failed|paused|unassigned|restarting|destroyed)-task-count
    name: kafka_connect_worker_connector_task_count
    labels: {connector: "$1", state: "$2"}
    type: GAUGE
```

Rules are matched **top-down** and the first match wins, so specific rules must come before generic ones. The broker config turns `BrokerTopicMetrics`, request and controller MBeans into `kafka_server_*` and friends. The Connect config adds the source-task, sink-task, task-error and offset-commit metrics used by the alerts.

**4. Built-in JVM metrics.** The agent also exports standard JVM metrics without any rule: `jvm_memory_bytes_used{area="heap"}`, `jvm_memory_bytes_max`, `jvm_gc_collection_seconds_*`, `jvm_threads_*`, `process_cpu_seconds_total`. Use these rather than hand-written rules for heap.

Check any endpoint: `curl -s localhost:9990/metrics | grep kafka_server_brokertopicmetrics_messagesin_total | head`.

### 4.2 Kafka Exporter (cluster view)

A standalone container that connects to the brokers as a Kafka client, so it needs no JMX:

```yaml
kafka-exporter:
  image: danielqsj/kafka-exporter:latest      # 1.12.0 in the reference run; pin a version
  command: [--kafka.server=kafka1:29092, --kafka.server=kafka2:29092, --kafka.server=kafka3:29092, --web.listen-address=:9308]
```

It provides `kafka_brokers`, per-partition offsets (throughput is `rate()` of these), consumer group lag and under-replicated partitions. It caches cluster metadata, so `kafka_brokers` can lag a broker outage by about a minute.

### 4.3 Oracle exporter (RAC and XStream)

Oracle's exporter runs SQL on a schedule and turns result columns into metrics.

1. **A read-only monitoring user** in the CDB root: [`oracle-database/19-create-monitoring-user.sql`](../oracle-database/19-create-monitoring-user.sql) creates `c##cdc_monitor` with `CREATE SESSION`, `SELECT_CATALOG_ROLE` and `CONTAINER_DATA=ALL`.
2. **Custom queries** in [`oracle-exporter/xstream-metrics.toml`](oracle-exporter/xstream-metrics.toml). Each `[[metric]]` becomes `oracledb_<context>_<column>`:

   ```toml
   [[metric]]
   context = "xstream_queue"
   labels = ["queue_table"]
   metricsdesc = { owner_instance = "RAC instance number that owns the XStream queue (capture + outbound run here)." }
   request = '''
   SELECT qt.owner || '.' || qt.queue_table AS queue_table, qt.owner_instance, ...
   FROM dba_capture c JOIN dba_queues q ON ... JOIN dba_queue_tables qt ON ...
   WHERE c.capture_name = 'CONFLUENT_XOUT1'
   '''
   ```
   → `oracledb_xstream_queue_owner_instance{queue_table="…"}`. A change in this value is the failover signal.
3. **The container** ([`docker/docker-compose.oracle-exporter.yml`](../docker/docker-compose.oracle-exporter.yml)): it reads `ORACLE_MONITOR_PASSWORD` and `ORACLE_MONITOR_CONNECT_STRING` (CDB service through SCAN) from `docker/.env`, mounts the TOML as `CUSTOM_METRICS`, and sets `DATABASE_MAXIDLECONNS`/`MAXOPENCONNS=10`. It's bound to `127.0.0.1:9161`.
4. Prometheus scrapes it every **30 s**, which is enough for dictionary views.

> No SQL comments inside `request`: the exporter joins lines, so `--` comments out the rest of the query (`ORA-00923`). The exporter's own default metrics (sessions, tablespace, alert log) log occasional errors with this read-only user; the XStream/RAC metrics aren't affected.

### 4.4 Downstream metrics

- **Python consumer** (JSON mode): uses `prometheus_client` and serves `:8000/metrics`. The key metric is `cdc_consumer_end_to_end_latency_seconds`, a histogram of Oracle change time (`source.ts_ms`) → PostgreSQL commit time, computed **after** the database commit. Snapshot records are excluded. The database and VM clocks must be NTP-synchronised.
- **JDBC sink connector** (Avro mode): no extra exporter. Its `sink-task-metrics` come through the Connect JMX agent (`kafka_connect_sink_task_metrics_sink_record_send_rate`, …).

---

## 5. Prometheus

Config: [`prometheus/prometheus.yml`](prometheus/prometheus.yml), mounted read-only with the rule files.

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s
rule_files:
  - /etc/prometheus/alerts/*.yml          # alerts + recording rules
scrape_config_files:
  - /etc/prometheus/scrape.d/*.yml        # optional targets, enabled at runtime
scrape_configs:
  - job_name: kafka-broker                # kafka1:9990, kafka2:9990, kafka3:9990
  - job_name: kafka-connect               # connect:9991
  - job_name: schema-registry             # schema-registry:9992
  - job_name: kafka-exporter              # kafka-exporter:9308
  - job_name: prometheus                  # localhost:9090
```

**Optional targets without false "down" alerts.** The Oracle exporter and the consumer only exist when you start them, so their scrape jobs live in [`prometheus/optional/`](prometheus/optional/). `docker/scripts/enable-prometheus-target.sh <name>` copies a job into `prometheus/scrape.d/` (mode 644, because Prometheus runs as `nobody`) and calls `POST /-/reload`, treating anything other than HTTP 200 as an error. `start-oracle-exporter.sh` and `start-downstream.sh` call it for you.

**Rules.**

| File | Content |
|------|---------|
| [`alerts/cdc-recording-rules.yml`](prometheus/alerts/cdc-recording-rules.yml) | 21 recording rules: per-hop throughput (`cdc:oracle_enqueue_rate:1m`, `cdc:connector_write_rate`, `cdc:kafka_cdc_messages_in:rate1m`, `cdc:jdbc_sink_write_rate`, …), latency (`cdc:e2e_latency_seconds:p50/p95/p99`, `cdc:oracle_capture_latency_seconds`, …), health (`cdc:connector_tasks_running`, `cdc:xstream_owner_instance`, …) |
| [`alerts/cdc-pipeline-alerts.yml`](prometheus/alerts/cdc-pipeline-alerts.yml) | 17 pipeline alerts (connector, Oracle/XStream, latency, Kafka), each with `severity`, `layer` and a `runbook` link |
| [`alerts/kafka-alerts.yml`](prometheus/alerts/kafka-alerts.yml) | 9 infrastructure alerts (targets down, JVM CPU and heap, consumer lag) |
| [`tests/cdc-alerts.test.yml`](prometheus/tests/cdc-alerts.test.yml) | `promtool` unit tests: failover, instance loss, connector stall, failed task, JVM CPU/heap |

Reload after editing rules or targets: `curl -X POST http://localhost:9090/-/reload` (expects HTTP 200). Data lives in the `prometheus-data` volume (default retention: 15 days).

---

## 6. Grafana

**Provisioned at startup.** Nothing is clicked together by hand:

| File | What it does |
|------|--------------|
| [`grafana/provisioning/datasources/datasources.yml`](grafana/provisioning/datasources/datasources.yml) | Prometheus datasource, `uid: prometheus`, URL `http://prometheus:9090`, default |
| [`grafana/provisioning/dashboards/dashboards.yml`](grafana/provisioning/dashboards/dashboards.yml) | Loads every JSON in `/var/lib/grafana/dashboards` into the **Oracle XStream CDC** folder, re-reads every 30 s |
| [`grafana/dashboards/cdc-operations.json`](grafana/dashboards/cdc-operations.json) | **Oracle XStream CDC - Operations**: health, per-hop throughput, latency, RAC/failover, errors, failover annotations |
| [`grafana/dashboards/kafka-overview.json`](grafana/dashboards/kafka-overview.json) | **Oracle XStream CDC - Kafka Overview**: JVM CPU/heap/threads, targets up, topic and connector throughput, lag |

**Credentials:** user `admin`, password from `GRAFANA_ADMIN_PASSWORD` in `docker/.env` (change it from the default).

**Access** through an SSH tunnel only (port 3000 isn't opened in OCI):

```bash
ssh -i <key> -L 3000:localhost:3000 opc@<vm-ip>                 # public VM
ssh -i <key> -p 2222 -N -L 3000:localhost:3000 opc@localhost    # private VM via the Bastion tunnel
# then open http://localhost:3000
```

Users with the **Viewer** role can open both dashboards (verified on Grafana 10.4.19). If you upgrade from 10.2.0, recreate the `grafana-data` volume so the dashboard permissions are written correctly.

---

## 7. Step-by-step setup

Prerequisite: the lab's base stack works ([Getting Started](../docs/GETTING-STARTED.md) phases 1–5). Run everything from the lab folder on the connector VM.

**Step 1: settings in `docker/.env`**

```bash
GRAFANA_ADMIN_PASSWORD=<choose-one>
# optional Oracle exporter (step 5)
ORACLE_MONITOR_PASSWORD=<c##cdc_monitor password>
ORACLE_MONITOR_CONNECT_STRING=racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service>
```

**Step 2: build and start with monitoring.** This builds the JMX-enabled images (`kafka-jmx`, `schema-registry-jmx`, `connect`) and starts brokers, Connect, Schema Registry, Kafka Exporter, Prometheus and Grafana:

```bash
./docker/scripts/start-docker-cluster-with-monitoring.sh
```

**Step 3: check every exporter answers.**

```bash
for p in 9990 9991 9992 9993 9994 9308; do printf "%s: " $p; curl -s -o /dev/null -w "%{http_code}\n" localhost:$p/metrics; done
# 9990-9992 brokers, 9993 Schema Registry, 9994 Connect, 9308 Kafka Exporter: all 200
docker exec kafka1 bash -c 'echo "KAFKA_OPTS=[${KAFKA_OPTS}]"'      # must be empty: agent is only in the broker process
```

**Step 4: check Prometheus targets.**

```bash
curl -s localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | "\(.labels.job) \(.health)"'
```

Expect `kafka-broker` ×3, `kafka-connect`, `schema-registry`, `kafka-exporter` and `prometheus`, all `up`.

**Step 5 (optional): Oracle exporter.**

```bash
sqlplus -L "sys@//<scan>:1521/<cdb-service> as sysdba" @oracle-database/19-create-monitoring-user.sql   # prompts for passwords
./docker/scripts/start-oracle-exporter.sh            # starts it with --no-deps and enables its scrape target
curl -s localhost:9161/metrics | grep -E '^oracledb_(rac|xstream|streams_pool)' | cut -d' ' -f1 | sort -u
```

Expect `oracledb_rac_*`, `oracledb_xstream_capture_*`, `oracledb_xstream_outbound_*`, `oracledb_xstream_queue_*`, `oracledb_xstream_config_enabled` and `oracledb_streams_pool_used_bytes`.

**Step 6 (optional): downstream metrics.** `./docker/scripts/start-downstream.sh` starts PostgreSQL and the consumer and enables the `cdc-consumer` target. The JDBC sink needs nothing extra.

**Step 7: Grafana.** Open http://localhost:3000 through the tunnel, log in as `admin`, then go to **Dashboards → Oracle XStream CDC**. Run a load (`oracle-database/run-generate-heavy-cdc-load.sh 100000`) and watch the panels move.

**Step 8: test the alert rules.**

```bash
docker run --rm -v "$PWD/monitoring/prometheus:/etc/prometheus:ro" --entrypoint promtool \
  prom/prometheus:v2.47.0 test rules /etc/prometheus/tests/cdc-alerts.test.yml     # SUCCESS
```

**Step 9 (optional): notifications.** Add an Alertmanager container and set `alerting.alertmanagers` in `prometheus.yml`. Route on the `severity` and `layer` labels to Slack, PagerDuty, email or OCI Notifications.

---

## 8. Verification checklist

| Check | Command | Expected |
|-------|---------|----------|
| Exporters answer | `curl -s -o /dev/null -w "%{http_code}" localhost:<port>/metrics` | 200 for 9990–9994, 9308 (and 9161, 8000 if enabled) |
| Targets up | Prometheus `/api/v1/targets` | all `up` |
| Rules loaded | `curl -s localhost:9090/api/v1/rules \| jq '[.data.groups[].rules[]] \| length'` | 47 (21 recording + 26 alerts) |
| Recording rules have data | `curl -s --get localhost:9090/api/v1/query --data-urlencode 'query=cdc:connector_tasks_running'` | non-empty result |
| Oracle view | `query=cdc:xstream_owner_instance` and `cdc:rac_open_instances` | owner instance number; 2 |
| JVM panels | `query=jvm_os_processcpuload` and `jvm_memory_bytes_used{area="heap"}` | one series per JVM (5) |
| Grafana | `curl -s -u admin:<pw> localhost:3000/api/search?type=dash-db` | both dashboards in folder *Oracle XStream CDC* |
| Alert tests | `promtool test rules …` | SUCCESS |

---

## 9. Ports

| Component | Container port | Host port on the VM | Exposed outside the VM? |
|-----------|----------------|---------------------|-------------------------|
| kafka1 / kafka2 / kafka3 JMX | 9990 | 9990 / 9991 / 9992 | No (no OCI ingress) |
| Schema Registry JMX | 9992 | 9993 | No |
| Connect JMX | 9991 | 9994 | No |
| Kafka Exporter | 9308 | 9308 | No |
| Oracle exporter | 9161 | 127.0.0.1:9161 | No (localhost only) |
| cdc-consumer metrics | 8000 | — (compose network only) | No |
| Prometheus | 9090 | 9090 | No (SSH tunnel) |
| Grafana | 3000 | 3000 | No (SSH tunnel) |

Prometheus scrapes container ports over the compose network; host ports are only for checks from the VM.

---

## 10. Pitfalls found on the reference RAC

| Symptom | Cause | Fix (in this repo) |
|---------|-------|---------------------|
| Brokers unhealthy, kafka1 exits at startup, Schema Registry times out | JMX agent in container-wide `KAFKA_OPTS`; CLI tools and healthchecks reuse it and clash on the port | Agent exported only in the server process `command` |
| Grafana CPU/heap panels empty; CPU/heap alerts never fire | Queries used `jvm_os_ProcessCpuLoad` (exported lowercase) and a heap rule that never matched the composite attribute | `jvm_os_processcpuload`, built-in `jvm_memory_bytes_*{area="heap"}` |
| Oracle target missing although the script said "enabled" | Scrape file created with a strict umask (unreadable for `nobody`); reload returned 500 | `chmod 644`; reload status checked |
| Random `driver: bad connection` from the Oracle exporter | Default `maxIdleConns=0` opens ~20 sessions per scrape | `DATABASE_MAXIDLECONNS/MAXOPENCONNS=10` |
| `ORA-00923` for two Oracle metrics | Inline `--` comment inside the TOML query | No comments inside `request` |
| `SELECT_CATALOG_ROLE` silently not granted | Comment after `;` on the `GRANT` line in SQL*Plus | Comment moved above the statement |
| Viewers get 403 on the dashboards | Grafana 10.2.0 provisioning bug | Grafana 10.4.19 + named folder |
| Starting the downstream stack recreated kafka1 without its agent | Compose resolved dependencies without the monitoring overlay | `up --no-deps` in the start scripts |
| `CDCConnectorStalled` false positives | Used "captured" (all redo scanned) instead of "enqueued" (for the connector) | `cdc:oracle_enqueue_rate:1m > 1` |
| "Targets Up" tiles red while healthy | Inverted thresholds in the Kafka Overview dashboard | Red = DOWN (0), green = UP (1) |

---

## 11. Extending: add a metric, panel or alert

1. **Find the MBean or column.** For JMX, list what the agent sees: `curl -s localhost:9994/metrics | grep <keyword>`. If it's missing, the domain isn't whitelisted or no rule matches. For Oracle, test the SQL as `c##cdc_monitor` first.
2. **Add a rule** to the right `jmx/*.yml` (above the generic rules) or a `[[metric]]` to `xstream-metrics.toml`, then restart that container (`docker restart connect`) or the exporter.
3. **Check the exported name**: remember `lowercaseOutputName: true`.
4. **Optional recording rule** in `cdc-recording-rules.yml` (`level:metric:operation`), then reload Prometheus.
5. **Panel:** edit in Grafana (UI updates are allowed), then export the JSON into `grafana/dashboards/` so it's kept in git.
6. **Alert:** add it to `cdc-pipeline-alerts.yml` with `severity`, `layer` and `runbook`, add a test case to `tests/cdc-alerts.test.yml`, and run `promtool test rules`.

---

## 12. Not covered

| Area | Status | Suggestion |
|------|--------|------------|
| VM host (CPU, memory, disk, network) | Not collected | Add `node_exporter` and a scrape job |
| PostgreSQL target database | Not collected (only the consumer and sink side) | Add `postgres_exporter` |
| Oracle connector lag (`MilliSecondsBehindSource`) | Connector 1.7.0 exposes no `debezium.oracle` MBeans | Use Oracle capture/send latency and end-to-end latency |
| End-to-end latency in Avro mode | Measured by the Python consumer (JSON mode) | Compare `source.ts_ms` in the sink target, or run the consumer alongside |
| Alert notifications | Alerts visible in Prometheus/Grafana only | Add Alertmanager (step 9) |
| Logs | Per-container `docker logs` only | Ship logs to OCI Logging, Loki or similar |
| Kafka Connect HA | Single worker | Run 2+ workers in production |

The original monitoring README from the first version of this lab is kept in [`archive/monitoring/README-original.md`](../archive/monitoring/README-original.md).
