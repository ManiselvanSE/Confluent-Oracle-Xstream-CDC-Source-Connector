# Oracle RAC on OCI → Kafka → PostgreSQL: End-to-End XStream CDC Pipeline

An end-to-end, self-managed Change Data Capture (CDC) pipeline on **Oracle Cloud Infrastructure (OCI)**. Changes from a 2-node **Oracle RAC** are captured with **XStream Out**, streamed into **Apache Kafka** by the **Confluent Oracle XStream CDC Source Connector**, and applied to **PostgreSQL** by a **JDBC sink connector** (or a small, readable Python consumer). Prometheus and Grafana monitor every hop.

```
Oracle RAC 19c  ──XStream Out──►  Kafka Connect     ──►  Kafka       ──►  Kafka Connect      ──►  PostgreSQL
(2 nodes, OCI)                    XStream CDC            3 brokers        JDBC sink connector
                                  source connector       (KRaft)          (or Python consumer)

        Prometheus + Grafana: health, throughput, latency and failover alerts across every hop
```

**What this demonstrates:**
- **Capture:** insert, update and delete changes from Oracle RAC with XStream Out (initial snapshot, then streaming)
- **Stream:** Kafka Connect and a 3-broker Kafka cluster (JSON, or Avro with Schema Registry)
- **Deliver:** PostgreSQL as typed, upserted tables via the JDBC sink connector, or as current state plus change history via the Python consumer. Both handle deletes and duplicates idempotently
- **Survive failures:** RAC failover with zero data loss across four scenarios, including what needs operator action
- **Operate:** Grafana dashboards, Prometheus alerts and runbooks for health, throughput, latency and failover detection

This project is a reproducible technical lab and architecture reference, validated on a real 2-node Oracle RAC 19c on OCI. See [Use Cases Covered](#use-cases-covered) for what you can do with it.

**Want to spin up the lab yourself?** Follow **[Getting Started](docs/GETTING-STARTED.md)**: prerequisites, components, and step-by-step setup from an empty OCI compartment to a working pipeline, then what to explore and how to tear it down.

**Already have RAC and a VM?** Use the condensed [Quick Start](#quick-start). Older and superseded material lives in [archive/](archive/README.md) and isn't needed for the workshop.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](../LICENSE)

---

## Table of Contents

- [Getting Started (spin up the lab)](docs/GETTING-STARTED.md)
- [Use Cases Covered](#use-cases-covered)
- [Who This Is For](#who-this-is-for)
- [Architecture Overview](#architecture-overview)
  - [Why two message formats (JSON and Avro)?](#why-two-message-formats-json-and-avro)
- [Environment Overview](#environment-overview)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Validation](#validation)
- [Oracle Database](#oracle-rac-on-oci-db-system)
- [Demo: End-to-End Flow](#demo-end-to-end-flow)
- [RAC Failover Lab](#rac-failover-lab)
- [Downstream Example (PostgreSQL)](#downstream-example-postgresql)
- [Screenshots](#screenshots)
- [Archive](archive/README.md)
- [Troubleshooting](#troubleshooting)
- [Prerequisites](#prerequisites)
- [License](#license)
- [About the Kafka Overview screenshot](#about-the-kafka-overview-screenshot)
- [References](#references)

---

## Use Cases Covered

| # | Use case | What you do | Main assets | Outcome |
|---|----------|-------------|-------------|---------|
| 1 | **Prepare Oracle RAC for CDC** | Check ARCHIVELOG (on by default on OCI), enable XStream and supplemental logging, create XStream users and the outbound server | [`oracle-database/01–06`](oracle-database/README.md) | A RAC database ready to stream changes, with least-privilege users |
| 2 | **Stream changes into Kafka** | Run a 3-broker KRaft cluster and Kafka Connect with the Oracle XStream CDC connector on an OCI VM | [`docker/`](docker/README.md), [`xstream-connector/`](xstream-connector/README.md) | Initial snapshot, then live insert/update/delete events in `racdb.ORDERMGMT.*` topics |
| 3 | **Live end-to-end demo** | Insert, update and delete a row in Oracle and watch the events arrive in Kafka | [Getting Started › Phase 6](docs/GETTING-STARTED.md#phase-6-verify-end-to-end), [Demo section](#demo-end-to-end-flow) | A 10-minute customer demo |
| 4 | **Onboard new tables** | Add a table to the capture/outbound rules and to the connector without rebuilding | [`11-add-table-to-cdc.sql`](oracle-database/11-add-table-to-cdc.sql) | Repeatable runbook for extending CDC scope |
| 5 | **RAC high availability (failover)** | Relocate or abort the instance running XStream under load; restart a broker or Connect | [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md), `17`/`18` SQL, `verify-cdc-sequence.sh` | Evidence that **no committed change is lost** (zero gaps), and how much duplication and downtime to expect |
| 6 | **Deliver CDC to a target system** | Apply CDC events to PostgreSQL, either with a **JDBC sink connector** (typed tables, Avro + Schema Registry) or a readable Python consumer (current state + change log) | [downstream/](downstream/README.md) | Idempotent upserts and deletes that absorb duplicates after failovers |
| 7 | **Observe the pipeline** | Build the observability layer from scratch: JMX exporters, Kafka Exporter, Oracle exporter, Prometheus rules and alerts, provisioned Grafana dashboards | [monitoring/README.md](monitoring/README.md) (setup), [OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md) (use) | Connector and Kafka throughput, lag and health at a glance |
| 8 | **Operational health at a glance** | Open the *Oracle XStream CDC - Operations* dashboard: one status per layer (Oracle capture, connector attached, tasks, brokers, RAC instances, firing alerts) | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o1-pipeline-health-at-a-glance) | Answer "is CDC flowing, and if not, which layer is broken?" in seconds |
| 9 | **Throughput per hop and bottleneck detection** | Compare changes/sec at each hop: Oracle capture → XStream outbound → connector → Kafka topics → target | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o2-throughput-per-hop-and-bottleneck-finding), Oracle exporter | Find the first hop that falls behind, instead of guessing |
| 10 | **End-to-end and per-hop latency SLOs** | Track p50/p95/p99 from Oracle commit to target commit, plus capture latency, consumer lag and freshness | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o3-latency-per-hop-and-end-to-end), downstream consumer metrics | A measurable SLO (e.g. p95 < 30s) with an alert when it's breached |
| 11 | **RAC failover detection** | Detect instance loss and XStream queue ownership moves; see capture move and the connector reconnect on the dashboard (failover annotations) | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o4-rac-failover-detection), `17`/`19` SQL, Oracle exporter | Failovers are noticed, timed and confirmed recovered, not discovered later |
| 12 | **Connector failure and silent-stall detection** | Alert on failed tasks, record errors, offset-commit failures, and "Oracle captures but the connector writes nothing" | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o5-connector-failure-and-stall-detection) | Catches the stuck-but-RUNNING case that status checks miss |
| 13 | **Alerting with runbooks** | 17 Prometheus alerts with severity, layer (DBA / platform / app routing) and a runbook entry each; unit-tested with `promtool` | [`cdc-pipeline-alerts.yml`](monitoring/prometheus/alerts/cdc-pipeline-alerts.yml), [runbook](monitoring/docs/OPERATIONAL-MONITORING.md#alert-runbook) | An on-call playbook ready to plug into Alertmanager, Slack, PagerDuty or OCI Notifications |
| 14 | **Measure and tune throughput** | Generate heavy Oracle load and watch every hop; apply connector, producer and JVM tuning | [`run-generate-heavy-cdc-load.sh`](oracle-database/run-generate-heavy-cdc-load.sh), [docs/PERFORMANCE-OPTIMIZATION.md](docs/PERFORMANCE-OPTIMIZATION.md), [reference results](docs/REFERENCE-DEPLOYMENT.md#throughput) | 200K inserts in Kafka ~13 s after load start on the reference RAC |
| 15 | **Troubleshoot real failures** | Diagnose ORA-12514, ORA-28000, missing grants, OCI driver and Connect issues | [troubleshooting/TROUBLESHOOTING.md](troubleshooting/TROUBLESHOOTING.md) | Field-tested fixes for the errors teams hit most in POCs |

> **Validation status:** the main path of every use case was run on a real 2-node Oracle RAC 19c on OCI (Dec 2026); see [docs/REFERENCE-DEPLOYMENT.md](docs/REFERENCE-DEPLOYMENT.md), which also lists [what wasn't tested](docs/REFERENCE-DEPLOYMENT.md#not-tested-in-this-run). Highlights: 200K inserts reached Kafka about 13 s after the load started; all four failover scenarios had **0 gaps**; the unplanned instance abort needed **manual recovery steps** (documented in the [failover lab](docs/RAC-FAILOVER-LAB.md#scenario-b-unplanned-failure-abort-the-owning-instance)). The run found and fixed 12 defects and 8 documentation gaps in the lab itself.

## Who This Is For

| Audience | Key takeaways |
|----------|---------------|
| **Oracle DBAs** | XStream Out setup on a RAC CDB/PDB, required grants, queue ownership and where capture runs, behaviour during failover |
| **Data and platform engineers** | Running the XStream connector yourself: Instant Client wiring in Connect, connector configuration, topic design, writing a correct CDC consumer |
| **Cloud architects** | OCI VCN, subnet and security rules for SCAN on port 1521; sizing reference; what is highly available and what is not (single Connect worker) |
| **SREs / operations** | Operations dashboard (health, per-hop throughput, latency, failover), 17 alerts with runbooks, failover runbook, connector recovery commands |
| **SEs and partners** | A reusable POC blueprint and demo script; swap in a customer's schema and network details |

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────────────────────┐
│ OCI Base Database Service: 2-node Oracle RAC (VM DB System, 19c/21c EE-EP)           │
│                                                                                      │
│  Instance 1 (XStream queue owner)          Instance 2                                │
│  - redo thread 1                           - redo thread 2                           │
│  - capture CONFLUENT_XOUT1: mines redo     - standby for XStream: planned moves      │
│    from ALL threads                          are automatic; after a crash an         │
│  - outbound server XOUT                      operator moves ownership (runbook)      │
│  - queue service SYS$<owner>.Q$_XOUT_n...  - serves application sessions             │
│                                                                                      │
│  SCAN listener racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521                          │
│  (routes the XStream service to whichever instance owns the queue)                   │
└──────────────────────────────────────────────────────────────────────────────────────┘
                              ^
                              |  TCP 1521, opened BY the VM (OCI thick driver via Instant Client)
                              |  LCRs stream back to the connector over this connection
                              |
┌──────────────────────────────────────────────────────────────────────────────────────┐
│ OCI Compute VM: Oracle Linux 9, Docker Compose, Oracle Instant Client                │
│                                                                                      │
│  Kafka Connect (1 worker): Oracle XStream CDC Source + optional PostgreSQL JDBC sink │
│        | JSON (default) or Avro + Schema Registry (JDBC sink path)                   │
│        v                                                                             │
│  Kafka KRaft: kafka1, kafka2, kafka3 (RF 3) -> racdb[_avro].ORDERMGMT.<TABLE> topics │
│  Schema Registry (used in Avro mode)                                                 │
│                                                                                      │
│  Optional: PostgreSQL <- cdc-consumer (JSON mode) or JDBC sink (Avro mode)           │
│  Optional: JMX exporters, Kafka Exporter, Prometheus, Grafana  (monitoring/)         │
│  Optional: Oracle exporter -> RAC CDB :1521, read-only c##cdc_monitor                │
│  SQL*Plus (Instant Client): setup, load and failover scripts -> RAC :1521            │
└──────────────────────────────────────────────────────────────────────────────────────┘

Admin workstation --SSH 22 (Bastion if the VM is private)--> Connector VM
Grafana 3000, Prometheus 9090, Connect REST 8083: reach them through an SSH tunnel

Data flow: DML on any RAC instance -> redo (per-instance thread) -> capture on the queue-owner
instance -> outbound server XOUT -> connector over SCAN:1521 -> Kafka topics (JSON or Avro)
-> JDBC sink connector (Avro) or Python consumer (JSON) -> PostgreSQL
```

**Key points**

- **RAC-aware capture:** one capture process on the queue-owner instance mines redo from *every* RAC thread. A **planned** move of queue ownership restarts capture, the outbound server and the `SYS$<owner>.Q$_XOUT_*` service on the new instance within seconds, and the connector re-attaches through SCAN on its own. After an **unplanned** instance crash the reference run needed three operator steps (start apply, move ownership, restart the connector task), with **zero data lost**. See the [RAC failover lab](docs/RAC-FAILOVER-LAB.md#scenario-b-unplanned-failure-abort-the-owning-instance).
- **Connection direction:** the connector VM opens the connection to SCAN on 1521. Oracle never connects out to the VM.
- **High availability:** source (RAC) and transport (3 brokers, RF 3) are highly available. Kafka Connect is a **single worker** in this lab; run 2+ workers in production.
- **Network exposure:** Kafka advertises `localhost:9092` and every endpoint is unauthenticated PLAINTEXT, so only processes on the VM can use Kafka. Before serving consumers on other hosts, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#network-components).

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for components, network rules and a diagram description you can redraw in Lucidchart or Draw.io.

### Why two message formats (JSON and Avro)?

The lab ships two configurations of the same source connector. They differ only in the Kafka converter, and you run **one at a time**:

| | **JSON mode (default)** | **Avro mode** |
|---|---|---|
| Connector config | [`oracle-xstream-rac-docker.json.example`](xstream-connector/oracle-xstream-rac-docker.json.example) | [`oracle-xstream-rac-docker-avro.json.example`](xstream-connector/oracle-xstream-rac-docker-avro.json.example) |
| Converter | `JsonConverter`, `schemas.enable=false` (schemaless) | `AvroConverter` + Schema Registry |
| Topics | `racdb.ORDERMGMT.<TABLE>` | `racdb_avro.ORDERMGMT.<TABLE>` |
| Downstream | Python `cdc-consumer` | Debezium JDBC sink connector |

**Why JSON is the default:** it is the fastest way to learn. Messages are human-readable in `kafka-console-consumer`, no Schema Registry is involved, and the Python consumer can parse them with plain `json`. The demo, the Python consumer and the end-to-end latency panels use JSON mode.

**Why Avro is also included:** schemaless JSON carries no column types, so a sink cannot know that a column is `NUMBER(19)` or `TIMESTAMP`. The JDBC sink connector needs records *with* schemas to create typed PostgreSQL tables, primary keys and upserts. Avro stores each table's schema once in Schema Registry, keeps messages compact and supports controlled schema evolution. This is the format we recommend for production.

**Why not both at the same time:** an XStream outbound server (`XOUT`) serves exactly **one** client, so only one source connector can be attached. The separate `racdb_avro.*` topic prefix keeps the two formats from ever mixing in one topic. Switching modes takes a few commands (stop one connector, start the other); see [downstream/README.md › Option B](downstream/README.md#option-b-jdbc-sink-connector-avro-mode). Both modes were validated end to end on the reference RAC. The four [failover scenarios](docs/RAC-FAILOVER-LAB.md#reference-results) were run in Avro mode with the JDBC sink applying in parallel; failover in JSON mode was not repeated (see [what was not tested](docs/REFERENCE-DEPLOYMENT.md)).

> In production, pick one format (normally Avro or Protobuf with Schema Registry). If you need several formats or many consumers, have them read the same Kafka topics rather than adding outbound servers.

---

## Environment Overview

| Item | Value |
|------|-------|
| **Cloud provider** | Oracle Cloud Infrastructure (OCI) |
| **Oracle RAC** | OCI Base Database Service VM DB System, 2-node RAC, Enterprise Edition Extreme Performance; validated on 19c (19.33) |
| **Connector VM** | OCI Compute, Oracle Linux 9, 4 OCPU / **32 GB** (reference run; 16 GB is enough without monitoring and downstream) |
| **Kafka** | Apache Kafka 3.9 (Confluent Platform 7.9) on Docker |

**Provisioning guides:**
- [Oracle RAC on OCI](https://docs.oracle.com/en/cloud/paas/db-shared/create-dbcs.html) – Create DB System
- [docs/GETTING-STARTED.md](docs/GETTING-STARTED.md) – network (public or private subnet), RAC DB System, connector VM, step by step
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) – components and network rules

---

## Quick Start

> First time, or starting from an empty OCI compartment? Use **[Getting Started](docs/GETTING-STARTED.md)**. It covers prerequisites, provisioning RAC and the VM, the values to collect, checkpoints and tear-down.

**A. Oracle RAC** (SQL*Plus as SYSDBA against the CDB, from any host with an Oracle client)

| Step | Action |
|------|--------|
| A1 | Run the scripts in `oracle-database/` in this order: **01 → 02 → 03 → 04 → 04b → 05 → 12 → 06**, then **08** to verify (`06` as `c##xstrmadmin`, the others as SYSDBA). 01 and 04 prompt for passwords: OCI requires 2+ digits and 2+ special characters (`_ # -`). See [Script Execution Order](#script-execution-order). |
| A2 | Get the XStream service name for the connector: `SELECT DISTINCT network_name FROM gv$services WHERE name LIKE '%XOUT%';` (looks like `SYS$C##XSTRMADMIN.Q$_XOUT_1…`) |

**B. Connector VM** (OCI Compute, Oracle Linux 9)

| Step | Action |
|------|--------|
| B1 | SSH to the VM (`ssh -i key.pem opc@<vm-ip>`, or through OCI Bastion for a private VM), then `sudo dnf install -y git jq unzip libaio libnsl` (`libnsl` is needed by SQL*Plus on OL9). If the boot volume is larger than the root filesystem: `sudo /usr/libexec/oci-growfs -y` |
| B2 | Get the project: `git clone --depth 1 https://github.com/ManiselvanSE/Confluent-Oracle-Xstream-CDC-Source-Connector.git && cp -r Confluent-Oracle-Xstream-CDC-Source-Connector/oracle-RAC-kafka-pipeline-setup-on-OCI ~/ && cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI` (or `scp -r` the folder from your workstation) |
| B3 | Install Docker: `sudo ./docker/scripts/install-docker.sh` (log out and back in so `opc` can use Docker) |
| B4 | Install [Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client/linux-x86-64-downloads.html) 19c (Basic + SQL*Plus), e.g. to `/opt/oracle/instantclient/instantclient_19_30`. The connector uses its OCI driver. |
| B5 | Configure: `cp docker/.env.example docker/.env` and set `ORACLE_INSTANTCLIENT_PATH` |
| B6 | Connector config: `cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json`, then edit it (git-ignored): `database.hostname` (SCAN), `database.dbname` (your CDB name, e.g. from `SELECT name FROM v$database`), `database.service.name` (from A2, escape `$` as `\\$`), `database.password` (c##cfltuser) |
| B7 | Start: `./docker/scripts/start-docker-cluster-with-monitoring.sh` (what the reference run used; `start-docker-cluster.sh` starts without Prometheus/Grafana) |
| B8 | Pre-create topics: `./docker/scripts/precreate-topics.sh` |
| B9 | Deploy the connector: `./docker/scripts/deploy-connector.sh` |
| B10 | Verify: `curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status \| jq .`, then run the [end-to-end demo](#demo-end-to-end-flow) |

**Detailed guides:**
- [docs/REFERENCE-DEPLOYMENT.md](docs/REFERENCE-DEPLOYMENT.md) – **Reference deployment on real RAC**: OCI steps, results, throughput, failover outcomes, issues fixed
- [docs/GETTING-STARTED.md](docs/GETTING-STARTED.md) – **Spin up the lab from scratch** (prerequisites, components, phase-by-phase setup, explore, tear down)
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) – Architecture diagram, network components
- [monitoring/README.md](monitoring/README.md) – **Observability setup from scratch**: JMX exporters, Kafka Exporter, Oracle exporter, Prometheus, Grafana, verification and pitfalls
- [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md) – **RAC failover lab**: abort or relocate the XStream instance under load and prove zero data loss
- [downstream/README.md](downstream/README.md) – **Downstream to PostgreSQL**: JDBC sink connector (typed tables) or a Python consumer (insert/update/delete, idempotent)
- [docs/PERFORMANCE-OPTIMIZATION.md](docs/PERFORMANCE-OPTIMIZATION.md) – **Throughput tuning** (connector, JVM, GC, serialization)
- [troubleshooting/TROUBLESHOOTING.md](troubleshooting/TROUBLESHOOTING.md) – common errors and fixes
- [archive/](archive/README.md) – superseded guides and untested extras, kept for reference only

### Demo Flow (5 steps)

1. **Oracle** – Run the scripts in `oracle-database/` (01 → 02 → 03 → 04 → 04b → 05 → 12 → 06) to enable XStream and create the outbound server  
2. **VM** – Install `libnsl` and Docker, extract Oracle Instant Client to `/opt/oracle/instantclient/instantclient_19_30`  
3. **Connector** – Copy `xstream-connector/oracle-xstream-rac-docker.json.example` to `oracle-xstream-rac-docker.json` (git-ignored) and set credentials  
4. **Start** – Run `./docker/scripts/start-docker-cluster-with-monitoring.sh`, `precreate-topics.sh`, `deploy-connector.sh`  
5. **Verify** – Insert into `ORDERMGMT.MTX_TRANSACTION_ITEMS`, consume from Kafka topic `racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS`

---

## Project Structure

```
oracle-RAC-kafka-pipeline-setup-on-OCI/
├── README.md
├── docs/
│   ├── GETTING-STARTED.md          # Spin up the lab from scratch (start here)
│   ├── ARCHITECTURE.md             # Components, RAC/XStream placement, network rules
│   ├── RAC-FAILOVER-LAB.md         # Failover scenarios A–D with reference results
│   ├── REFERENCE-DEPLOYMENT.md     # Real-RAC run: OCI steps, results, issues fixed
│   └── PERFORMANCE-OPTIMIZATION.md # Throughput tuning
├── oracle-database/                # SQL scripts (01→06 incl. 04b and 12; see README)
│   ├── 01…06, 04b, 12              # Schema, XStream, users, grants, outbound server
│   ├── 08, 09, 10, 11              # Verify, check/start, teardown, add a table
│   ├── 16 + run-generate-heavy-cdc-load.sh   # Load generator
│   ├── 17 + 18 + run-failover-marker-load.sh # RAC placement + failover lab load
│   ├── 19-create-monitoring-user.sql         # Read-only user for the Oracle exporter
│   ├── tnsnames.ora.example
│   └── unlock-ordermgmt.sh
├── docker/                         # 3-broker Kafka (KRaft), Connect, Schema Registry
│   ├── docker-compose.yml (+ .monitoring / .downstream / .oracle-exporter overlays)
│   ├── Dockerfile.connect          # XStream CDC source + Debezium JDBC sink
│   ├── .env.example
│   └── scripts/                    # install, start/stop, precreate topics, deploy connector/sink,
│                                   # enable Prometheus targets, verify-cdc-sequence, increase-rf-to-3
├── xstream-connector/              # Connector config templates (JSON mode and Avro mode)
├── monitoring/                     # Prometheus, Grafana (Kafka Overview + CDC Operations), JMX,
│                                   # Oracle exporter queries, alerts, recording rules, alert tests
├── downstream/                     # PostgreSQL: Python consumer (JSON) or JDBC sink (Avro)
├── troubleshooting/TROUBLESHOOTING.md
├── screenshots/                    # Real dashboard captures from the reference deployment
└── archive/                        # Superseded guides and untested extras (reference only)
```

---

## Validation

Before configuring the connector, verify Oracle RAC is healthy: both instances open (`srvctl status database -db <db_unique_name>`, or the `gv$instance` check in [Getting Started › 3.4](docs/GETTING-STARTED.md#34-test-connectivity-to-rac-once-phase-2-is-done)) and XStream placement as expected ([`17-rac-xstream-placement.sql`](oracle-database/17-rac-xstream-placement.sql)).

**RAC status (on a DB node, as `oracle`):**
```bash
srvctl status database -db <db_unique_name> -verbose    # both instances running, services online
```

**Connector status:**
```bash
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq .
```

---

## Oracle RAC on OCI DB System

The Oracle RAC database runs on **OCI DB System** (managed). It must have XStream enabled and the outbound server configured.

**Provisioning:** See [Create Oracle Base Database (DB System)](https://docs.oracle.com/en/cloud/paas/db-shared/create-dbcs.html). For RAC, use a RAC-enabled shape. Prerequisites: Oracle 19c or 21c, ARCHIVELOG mode.

**Version:** 19c or 21c Enterprise Edition. XStream requires `enable_goldengate_replication=TRUE`.

Run the SQL scripts in [oracle-database/](oracle-database/) in this order: **01 → 02 → 03 → 04 → 04b → 05 → 12 → 06** (12 before 06 so the demo table is captured), then 08 to verify.

### Prerequisites

| Requirement | Check |
|-------------|-------|
| Oracle 19c/21c Enterprise Edition (RAC on OCI Base Database Service needs Extreme Performance) | `SELECT banner_full FROM v$version;` |
| ARCHIVELOG mode | `SELECT LOG_MODE FROM V$DATABASE;` |
| XStream enabled | `SELECT VALUE FROM V$PARAMETER WHERE NAME = 'enable_goldengate_replication';` |

### Script Execution Order

| # | Script | Purpose |
|---|--------|---------|
| 01 | `01-create-sample-schema.sql` | ORDERMGMT schema and tables |
| 02 | `02-enable-xstream.sql` | Enable XStream replication |
| 03 | `03-supplemental-logging.sql` | Supplemental logging |
| 04 | `04-create-xstream-users.sql` | XStream admin and connect users (prompts for passwords) |
| 04b | `04b-grant-ordermgmt-select.sql` | **Required:** SELECT on ORDERMGMT tables for the connector user (otherwise only some topics appear) |
| 05 | `05-load-sample-data.sql` | Sample data |
| 06 | `06-create-outbound-ordermgmt.sql` | XStream Out outbound server |
| 12 | `12-create-mtx-transaction-items.sql` | Demo/failover table (run before 06) |
| 08–11, 16–19 | See [oracle-database/README.md](oracle-database/README.md) | Verify, start, teardown, add a table, load, RAC placement, failover load, monitoring user |

---

## Demo: End-to-End Flow

### 1. Start watching the topic (new events only)

```bash
docker exec kafka2 kafka-console-consumer \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --topic racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS
```

Leave it running. Without `--from-beginning` it shows only new changes, so existing snapshot rows don't hide your insert.

### 2. Insert a row in Oracle (another terminal, as `ordermgmt`)

```sql
INSERT INTO ORDERMGMT.MTX_TRANSACTION_ITEMS (
  TRANSFER_ID, PARTY_ID, USER_TYPE, ENTRY_TYPE, ACCOUNT_ID,
  TRANSFER_DATE, TRANSACTION_TYPE, SECOND_PARTY, PROVIDER_ID,
  TXN_SEQUENCE_NUMBER, PAYMENT_TYPE_ID, SECOND_PARTY_PROVIDER_ID, UNIQUE_SEQ_NUMBER,
  REQUESTED_VALUE, APPROVED_VALUE, TRANSFER_STATUS, USER_NAME
) VALUES (
  'TRF001', 'P001', 'REG', 'DR', 'ACC001',
  SYSDATE, 'TRANS', 'P002', 1,
  1001, 1, 1, 'SEQ-MTX-001-' || TO_CHAR(SYSDATE,'YYYYMMDDHH24MISS'),
  1000, 1000, 'COM', 'DemoUser'
);
COMMIT;
```

Within a few seconds the consumer prints a Debezium-style JSON event with `"op":"c"` and your row under `"after"`. An `UPDATE` gives `"op":"u"` (with `before` and `after`), a `DELETE` gives `"op":"d"` followed by a tombstone (`null`).

---

## RAC Failover Lab

The main reason to run CDC on RAC is that it survives instance loss. [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md) walks through four scenarios while numbered rows are inserted continuously:

| Scenario | Failure | What it proves |
|----------|---------|----------------|
| A | Planned queue relocation (`DBMS_AQADM.ALTER_QUEUE_TABLE`) | Controlled switchover for maintenance |
| B | `srvctl stop instance -stopoption abort -force` on the XStream instance | Zero data loss even after a long capture outage; recovery needed operator steps in the reference run (runbook included) |
| C | Stop one Kafka broker | RF=3 transport keeps working |
| D | Restart Kafka Connect | Resume from stored offsets, no re-snapshot |

```bash
ORDMGMT_PWD='<pwd>' ./oracle-database/run-failover-marker-load.sh abort1 3000 100   # load (auto-resumes)
./docker/scripts/verify-cdc-sequence.sh abort1 3000                                 # gaps / duplicates (FORMAT=avro in Avro mode)
```

Pass criterion: **zero gaps**. Duplicates are possible with at-least-once delivery. Reference results (all four scenarios: 0 gaps, 0 duplicates): [RAC-FAILOVER-LAB.md › Reference results](docs/RAC-FAILOVER-LAB.md#reference-results).

---

## Downstream Example (PostgreSQL)

[downstream/](downstream/README.md) completes the pipeline into **PostgreSQL** (a container on the connector VM) in one of two ways:

- **JDBC sink connector** (Debezium JDBC sink in the same Connect worker, Avro mode): typed tables per source table, upserts and deletes, tables created automatically. Deploy with `./docker/scripts/deploy-jdbc-sink.sh`.
- **Python consumer** (JSON mode, default): a small, readable program that maintains a `cdc_current` table and a `cdc_events` change log, showing idempotent writes, SCN ordering and commit-after-write offsets.

An XStream outbound server serves one client, so the source runs in either JSON or Avro mode. See [Why two message formats](#why-two-message-formats-json-and-avro) and the [comparison](downstream/README.md).

```bash
./docker/scripts/start-downstream.sh
docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql
```

---

## Screenshots

All captures come from the [reference deployment](docs/REFERENCE-DEPLOYMENT.md) on a real 2-node Oracle RAC 19c. Times are IST (UTC+5:30).

### Operations dashboard: load test and failovers

![Oracle XStream CDC - Operations dashboard during load test and failovers](screenshots/grafana-cdc-operations-overview.png)

*A 200K-row load test, then failover scenarios A (planned relocation), C (broker loss) and D (Connect restart). Pipeline health on top, changes per second at every hop, and end-to-end latency (p95 ≈ 1 min while the Python consumer caught up with the burst). The rising "Target freshness" line after ~21:40 is expected: the lab had switched to Avro mode, so the Python consumer was idle.* Full dashboard: [load test and A, C, D](screenshots/grafana-cdc-operations-load-and-failovers.png).

### RAC failover: unplanned instance crash (scenario B)

![RAC and failover row during the instance abort](screenshots/grafana-cdc-failover-rac-row.png)

*The instance running XStream was aborted: open instances drop 2 → 1 (and return after restart), the XStream owner moves 2 → 1 at the recovery step, and Oracle capture and the connector catch up together once the connector re-attaches (orange band = critical alerts firing). Result: zero missing changes.* Full dashboard: [scenario B](screenshots/grafana-cdc-operations-failover.png).

### Kafka Overview dashboard

![Oracle XStream CDC - Kafka Overview](screenshots/grafana-kafka-overview.png)

*JVM CPU and heap for brokers, Connect and Schema Registry, scrape targets, topic and connector throughput during a 150K-row load. The throughput panels average over 5 minutes, so short bursts read lower than the actual rate.*

---

## Troubleshooting

See [troubleshooting/TROUBLESHOOTING.md](troubleshooting/TROUBLESHOOTING.md).

**Common errors:**

| Error | Cause | Fix |
|-------|-------|-----|
| **ORA-12514** | XStream service name changed | Query `gv$SERVICES` for `network_name`, update `database.service.name` |
| **ORA-28000** | ordermgmt locked | Run `unlock-ordermgmt.sh` with SYSDBA_PWD, NEW_ORDMGMT_PWD |
| **Connection reset** | Connect not ready or Oracle JARs missing | Wait 60s; verify `ojdbc8.jar`, `xstreams.jar` in connector lib |
| **No suitable driver (OCI)** | LD_LIBRARY_PATH or JARs | Check connect-entrypoint.sh, Instant Client mount |
| **Connector FAILED** | DB connectivity, user, service | Inspect `trace` in status response |
| **Connection to node 1/3** | Wrong bootstrap | Use `kafka1:29092,kafka2:29092,kafka3:29092` (not localhost) |
| **ORA-20000 / ORA-28003** when creating users | OCI password policy | 2+ uppercase, 2+ lowercase, 2+ digits, 2+ special (`_ # -`) |
| **libnsl.so.1: cannot open shared object** | SQL*Plus on OL9 | `sudo dnf install -y libnsl` |
| **Connector FAILED with OCI-03113** after an instance crash | XStream instance lost | Runbook: [`XStreamCaptureNotRunning`](monitoring/docs/OPERATIONAL-MONITORING.md#xstreamcapturenotrunning) (start apply, move queue ownership, restart task) |
| **CRS-2974** from `srvctl stop instance` | PDB service runs on it | Add `-force` |

### RAC Validation

On a DB node, as `oracle`: `srvctl status database -db <db_unique_name> -verbose` should show every instance running with its services online. Where XStream runs: [`17-rac-xstream-placement.sql`](oracle-database/17-rac-xstream-placement.sql). If an instance is down, fix RAC before proceeding.

### Status Commands

```bash
# Containers
docker ps --format '{{.Names}}: {{.Status}}' | grep -E 'kafka|connect|schema'

# Connector
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq .

# Topics
docker exec kafka2 kafka-topics --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 --list | grep racdb
```

---

## Prerequisites

**Checklist before starting:**

| Item | Check |
|------|-------|
| OCI tenancy | Compute + DB System access |
| Oracle RAC | OCI Base Database Service, 2-node RAC, 19c/21c, Enterprise Edition Extreme Performance, ARCHIVELOG |
| XStream enabled | `SELECT VALUE FROM V$PARAMETER WHERE NAME='enable_goldengate_replication'` = TRUE |
| Connector VM | Oracle Linux 9, 4 OCPU / 32 GB recommended (16 GB minimum without monitoring/downstream); packages `git jq unzip libaio libnsl` |
| Docker + Compose | `docker --version`, `docker compose version` |
| Oracle Instant Client | Basic + SQL*Plus at path in `docker/.env` |
| Network | VM can reach RAC SCAN on port 1521 |
| Licenses | Oracle GoldenGate license for XStream use (confirm with Oracle); Confluent license for the XStream CDC connector (30-day trial for POCs) |

---

## License

This project is licensed under the [MIT License](../LICENSE) of the parent repository.

**Note:** The MIT license covers the scripts and docs in this project only. The Oracle XStream CDC connector is a Confluent Premium connector under a separate Confluent license (a 30-day trial is available for POCs). Oracle Database, XStream and Instant Client are subject to Oracle licensing.

**Lab disclaimer:** This is a reference lab, not a production-hardened deployment. Before any production use, review security (TLS, secrets management, network exposure), sizing and HA.

---

## About the Kafka Overview screenshot

The [Kafka Overview screenshot](#kafka-overview-dashboard) is from the reference deployment. The panels cover:
- **CPU and JVM heap** for each broker, Connect and Schema Registry (`jvm_os_processcpuload`, `jvm_memory_bytes_used{area="heap"}`)
- **Targets Up:** scrape health of every exporter
- **Kafka and CDC throughput:** messages/sec into CDC topics; **connector throughput:** records/sec written by the XStream connector
- **Consumer group lag** for downstream consumers

The dashboard is part of the optional monitoring stack (see [monitoring/README.md](monitoring/README.md)). For per-hop throughput, latency and failover detection use the **Operations** dashboard ([OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md)). An older capture from the original lab environment is kept in [archive/screenshots/](archive/screenshots/).

---

## References

- [Confluent Oracle XStream CDC Connector](https://docs.confluent.io/kafka-connectors/oracle-xstream-cdc-source/current/overview.html)
- [Oracle XStream Out Configuration](https://docs.oracle.com/en/database/oracle/oracle-database/19/xstrm/configuring-xstream-out.html)
