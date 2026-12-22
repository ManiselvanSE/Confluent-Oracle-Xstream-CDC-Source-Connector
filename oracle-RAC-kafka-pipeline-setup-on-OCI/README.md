# Oracle RAC on OCI with Kafka XStream CDC Pipeline

A self-managed Oracle CDC (Change Data Capture) pipeline using the **Confluent Oracle XStream CDC Connector**, streaming changes from **Oracle RAC on OCI DB System** to **Apache Kafka**. All infrastructure runs on **Oracle Cloud Infrastructure (OCI)**.

**What this demonstrates:** Oracle RAC change capture with XStream Out, Kafka Connect on a multi-broker Kafka cluster, RAC failover without data loss, an idempotent downstream consumer, and optional monitoring and load testing on OCI. This project is a reproducible technical lab and architecture reference. See [Use Cases Covered](#use-cases-covered) for what you can do with it.

**Want to spin up the lab yourself?** Follow **[Getting Started](docs/GETTING-STARTED.md)**: prerequisites, components, and step-by-step setup from an empty OCI compartment to a working pipeline, then what to explore and how to tear it down.

**New here?** The [Project Guide](PROJECT_GUIDE.md) maps all the documentation. The [Quick Start](#quick-start) below is the condensed version for people who already have RAC and a VM.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](../LICENSE)

---

## Table of Contents

- [Getting Started (spin up the lab)](docs/GETTING-STARTED.md)
- [Use Cases Covered](#use-cases-covered)
- [Who This Is For](#who-this-is-for)
- [Architecture Overview](#architecture-overview)
- [Project Guide](PROJECT_GUIDE.md)
- [Environment Overview](#environment-overview)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Validation](#validation)
- [Oracle Database](#oracle-rac-on-oci-db-system)
- [Demo: End-to-End Flow](#demo-end-to-end-flow)
- [RAC Failover Lab](#rac-failover-lab)
- [Downstream Example (PostgreSQL)](#downstream-example-postgresql)
- [Screenshots](#screenshots)
- [Troubleshooting](#troubleshooting)
- [Prerequisites](#prerequisites)
- [License](#license)
- [About the Screenshot](#about-the-screenshot)
- [References](#references)

---

## Use Cases Covered

| # | Use case | What you do | Main assets | Outcome |
|---|----------|-------------|-------------|---------|
| 1 | **Prepare Oracle RAC for CDC** | Enable ARCHIVELOG, XStream and supplemental logging; create XStream users and the outbound server | [`oracle-database/01–06`](oracle-database/README.md) | A RAC database ready to stream changes, with least-privilege users |
| 2 | **Stream changes into Kafka** | Run a 3-broker KRaft cluster and Kafka Connect with the Oracle XStream CDC connector on an OCI VM | [`docker/`](docker/README.md), [`xstream-connector/`](xstream-connector/README.md) | Initial snapshot, then live insert/update/delete events in `racdb.ORDERMGMT.*` topics |
| 3 | **Live end-to-end demo** | Insert a row in Oracle and watch it arrive as a Debezium-style event in Kafka | [docs/DEMO.md](docs/DEMO.md) | A 10-minute customer demo script |
| 4 | **Onboard new tables** | Add a table to the capture/outbound rules and to the connector without rebuilding | `11-add-table-to-cdc.sql`, [`13-onboard-mtx-transaction-items.md`](oracle-database/13-onboard-mtx-transaction-items.md) | Repeatable runbook for extending CDC scope |
| 5 | **RAC high availability (failover)** | Relocate or abort the instance running XStream under load; restart a broker or Connect | [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md), `17`/`18` SQL, `verify-cdc-sequence.sh` | Evidence that **no committed change is lost** (zero gaps), and how much duplication and downtime to expect |
| 6 | **Deliver CDC to a target system** | Apply CDC events to PostgreSQL, either with a **JDBC sink connector** (typed tables, Avro + Schema Registry) or a readable Python consumer (current state + change log) | [downstream/](downstream/README.md) | Idempotent upserts and deletes that absorb duplicates after failovers |
| 7 | **Observe the pipeline** | Run Prometheus, Grafana and JMX exporters with ready-made dashboards and alerts | [monitoring/](monitoring/README.md) | Connector and Kafka throughput, lag and health at a glance |
| 8 | **Operational health at a glance** | Open the *Oracle XStream CDC - Operations* dashboard: one status per layer (Oracle capture, connector attached, tasks, brokers, RAC instances, firing alerts) | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o1-pipeline-health-at-a-glance) | Answer "is CDC flowing, and if not, which layer is broken?" in seconds |
| 9 | **Throughput per hop and bottleneck detection** | Compare changes/sec at each hop: Oracle capture → XStream outbound → connector → Kafka topics → target | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o2-throughput-per-hop-and-bottleneck-finding), Oracle exporter | Find the first hop that falls behind, instead of guessing |
| 10 | **End-to-end and per-hop latency SLOs** | Track p50/p95/p99 from Oracle commit to target commit, plus capture latency, consumer lag and freshness | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o3-latency-per-hop-and-end-to-end), downstream consumer metrics | A measurable SLO (e.g. p95 < 30s) with an alert when it's breached |
| 11 | **RAC failover detection** | Detect instance loss and XStream queue ownership moves; see capture move and the connector reconnect on the dashboard (failover annotations) | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o4-rac-failover-detection), `17`/`19` SQL, Oracle exporter | Failovers are noticed, timed and confirmed recovered, not discovered later |
| 12 | **Connector failure and silent-stall detection** | Alert on failed tasks, record errors, offset-commit failures, and "Oracle captures but the connector writes nothing" | [monitoring/docs/OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o5-connector-failure-and-stall-detection) | Catches the stuck-but-RUNNING case that status checks miss |
| 13 | **Alerting with runbooks** | 17 Prometheus alerts with severity, layer (DBA / platform / app routing) and a runbook entry each; unit-tested with `promtool` | [`cdc-pipeline-alerts.yml`](monitoring/prometheus/alerts/cdc-pipeline-alerts.yml), [runbook](monitoring/docs/OPERATIONAL-MONITORING.md#alert-runbook) | An on-call playbook ready to plug into Alertmanager, Slack, PagerDuty or OCI Notifications |
| 14 | **Measure and tune throughput** | Generate heavy Oracle load and Kafka step tests; apply connector, producer and JVM tuning | [load-testing/](load-testing/README.md), [docs/PERFORMANCE-OPTIMIZATION.md](docs/PERFORMANCE-OPTIMIZATION.md) | Bottleneck analysis; >10K records/sec reached in this lab environment |
| 15 | **Troubleshoot real failures** | Diagnose ORA-12514, ORA-28000, missing grants, OCI driver and Connect issues | [troubleshooting/TROUBLESHOOTING.md](troubleshooting/TROUBLESHOOTING.md) | Field-tested fixes for the errors teams hit most in POCs |

> **Validation status:** use cases 1–4, 7, 14 and 15 were run in the reference OCI environment. The use case 6 consumer was tested against Kafka and PostgreSQL with replayed, duplicated and out-of-order events. For use cases 8–13, the alert rules pass `promtool` unit tests (failover, instance loss, stall, failed task), every dashboard query was checked against Prometheus, and end-to-end latency was verified with the consumer. The Oracle exporter queries (needed for the Oracle panels) and the use case 5 failover scripts have not yet been run against RAC. Record your results in the failover lab's results table.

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
│  - capture CONFLUENT_XOUT1: mines redo     - standby for XStream: takes over         │
│    from ALL threads                          queue ownership on failover             │
│  - outbound server XOUT                    - serves application sessions             │
│  - queue service SYS$SYS.Q$_XOUT_n...                                                │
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
instance -> outbound server XOUT -> connector over SCAN:1521 -> Kafka topics (JSON) -> consumers
```

**Key points**

- **RAC-aware capture:** one capture process on the queue-owner instance mines redo from *every* RAC thread. If that instance fails, queue ownership, capture, the outbound server and the `SYS$SYS.Q$_XOUT_*` service move to a surviving instance. The connector reconnects through SCAN. See the [RAC failover lab](docs/RAC-FAILOVER-LAB.md).
- **Connection direction:** the connector VM opens the connection to SCAN on 1521. Oracle never connects out to the VM.
- **High availability:** source (RAC) and transport (3 brokers, RF 3) are highly available. Kafka Connect is a **single worker** in this lab; run 2+ workers in production.
- **Network exposure:** Kafka advertises `localhost:9092` and every endpoint is unauthenticated PLAINTEXT, so only processes on the VM can use Kafka. Before serving consumers on other hosts, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#network-components).

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for components, network rules and a diagram description you can redraw in Lucidchart or Draw.io.

---

## Environment Overview

| Item | Value |
|------|-------|
| **Cloud provider** | Oracle Cloud Infrastructure (OCI) |
| **Oracle RAC** | OCI DB System (Managed); 19c or 21c |
| **Connector VM** | OCI Compute; Oracle Linux 9; VM.Standard.E4.Flex (4 OCPUs, 16 GB) |
| **Kafka** | Apache Kafka 3.9 (Confluent Platform 7.9) on Docker |

**Provisioning guides:**
- [Oracle RAC on OCI](https://docs.oracle.com/en/cloud/paas/db-shared/create-dbcs.html) – Create DB System
- [docs/OCI-VM-SETUP.md](docs/OCI-VM-SETUP.md) – VCN, subnet, compute VM, security rules
- [docs/OCI-DB-SYSTEM-SETUP.md](docs/OCI-DB-SYSTEM-SETUP.md) – DB System configuration reference (screenshots with sensitive data masked)

---

## Quick Start

> First time, or starting from an empty OCI compartment? Use **[Getting Started](docs/GETTING-STARTED.md)**. It covers prerequisites, provisioning RAC and the VM, the values to collect, checkpoints and tear-down.

**A. Oracle RAC** (SQL*Plus as SYSDBA against the CDB, from any host with an Oracle client)

| Step | Action |
|------|--------|
| A1 | Run `oracle-database/01` → `06` in order, **including `04b-grant-ordermgmt-select.sql`**. Scripts 01 and 04 prompt for the new users' passwords. See [Script Execution Order](#script-execution-order). |
| A2 | Get the XStream service name for the connector: `SELECT network_name FROM gv$services WHERE name LIKE '%XOUT%';` |

**B. Connector VM** (OCI Compute, Oracle Linux 9)

| Step | Action |
|------|--------|
| B1 | SSH to the VM: `ssh -i key.pem opc@<vm-ip>`, then `sudo dnf install -y git jq` |
| B2 | Get the project: `git clone --depth 1 https://github.com/ManiselvanSE/Confluent-Oracle-Xstream-CDC-Source-Connector.git && cp -r Confluent-Oracle-Xstream-CDC-Source-Connector/oracle-RAC-kafka-pipeline-setup-on-OCI ~/ && cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI` (or `scp -r` the folder from your workstation) |
| B3 | Install Docker: `sudo ./docker/scripts/install-docker.sh` (log out and back in so `opc` can use Docker) |
| B4 | Install [Oracle Instant Client](https://www.oracle.com/database/technologies/instant-client/linux-x86-64-downloads.html) 19c (Basic + SQL*Plus), e.g. to `/opt/oracle/instantclient/instantclient_19_30`. The connector uses its OCI driver. |
| B5 | Configure: `cp docker/.env.example docker/.env` and set `ORACLE_INSTANTCLIENT_PATH` |
| B6 | Connector config: `cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json`, then edit it (git-ignored): `database.hostname` (SCAN), `database.service.name` (from A2, escape `$` as `\\$`), `database.password` (c##cfltuser) |
| B7 | Start: `./docker/scripts/start-docker-cluster.sh` (or `start-docker-cluster-with-monitoring.sh` for Prometheus/Grafana) |
| B8 | Pre-create topics: `./docker/scripts/precreate-topics.sh` |
| B9 | Deploy the connector: `./docker/scripts/deploy-connector.sh` |
| B10 | Verify: `curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status \| jq .`, then run the [end-to-end demo](#demo-end-to-end-flow) |

**Detailed guides:**
- [docs/GETTING-STARTED.md](docs/GETTING-STARTED.md) – **Spin up the lab from scratch** (prerequisites, components, phase-by-phase setup, explore, tear down)
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) – Architecture diagram, network components
- [docs/OCI-VM-SETUP.md](docs/OCI-VM-SETUP.md) – VCN, subnet, VM, security rules
- [docs/IMPLEMENTATION-GUIDE.md](docs/IMPLEMENTATION-GUIDE.md) – **Complete end-to-end implementation guide**
- [docs/EXECUTION-GUIDE.md](docs/EXECUTION-GUIDE.md) – Legacy standalone-install reference (Oracle SQL steps still valid)
- [docs/VALIDATION.md](docs/VALIDATION.md) – RAC status check, validation steps
- [docs/DEMO.md](docs/DEMO.md) – Step-by-step live demo script
- [monitoring/README.md](monitoring/README.md) – **Monitoring setup** (Grafana, Prometheus, JMX exporters)
- [load-testing/README.md](load-testing/README.md) – **Load testing** (end-to-end CDC load and Kafka capacity step tests)
- [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md) – **RAC failover lab**: abort or relocate the XStream instance under load and prove zero data loss
- [downstream/README.md](downstream/README.md) – **Downstream to PostgreSQL**: JDBC sink connector (typed tables) or a Python consumer (insert/update/delete, idempotent)
- [docs/PERFORMANCE-OPTIMIZATION.md](docs/PERFORMANCE-OPTIMIZATION.md) – **Ultra high-throughput tuning** (connector, JVM, GC, serialization) — validated **>10K records/sec** on a 500K-row load in this lab environment (see doc for setup; results vary by environment)

### Demo Flow (5 steps)

1. **Oracle** – Run SQL scripts 01→06 in `oracle-database/` to enable XStream and create outbound server  
2. **VM** – Install Docker, extract Oracle Instant Client to `/opt/oracle/instantclient/instantclient_19_30`  
3. **Connector** – Copy `xstream-connector/oracle-xstream-rac-docker.json.example` to `oracle-xstream-rac-docker.json` (git-ignored) and set credentials  
4. **Start** – Run `./docker/scripts/start-docker-cluster.sh`, `precreate-topics.sh`, `deploy-connector.sh`  
5. **Verify** – Insert into `ORDERMGMT.MTX_TRANSACTION_ITEMS`, consume from Kafka topic `racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS`

---

## Project Structure

```
oracle-RAC-kafka-pipeline-setup-on-OCI/
├── README.md
├── docker/                         # 3-broker Kafka cluster (primary)
│   ├── docker-compose.yml
│   ├── docker-compose.monitoring.yml
│   ├── docker-compose.downstream.yml
│   ├── Dockerfile.connect
│   ├── .env.example
│   ├── xstream-connector-docker.json.example
│   └── scripts/
│       ├── start-docker-cluster.sh
│       ├── stop-docker-cluster.sh
│       ├── precreate-topics.sh
│       ├── deploy-connector.sh
│       ├── complete-migration-on-vm.sh
│       ├── increase-rf-to-3.sh     # Raise existing CDC + Connect internal topics to RF 3
│       ├── verify-cdc-sequence.sh  # RAC failover lab: gap/duplicate check
│       ├── start-downstream.sh     # Optional PostgreSQL + Python consumer
│       ├── deploy-jdbc-sink.sh     # Optional PostgreSQL JDBC sink connector
│       └── install-docker.sh
├── oracle-database/                # SQL scripts (run 01→14 in order)
│   ├── 01-14*.sql                  # Schema, XStream, outbound, verification
│   ├── tnsnames.ora.example        # TNS template (copy to tnsnames.ora)
│   ├── 15-generate-cdc-throughput.sql
│   ├── 16-generate-heavy-cdc-load.sql
│   ├── run-generate-cdc-throughput.sh
│   ├── run-generate-heavy-cdc-load.sh
│   ├── 17-rac-xstream-placement.sql   # RAC: where XStream runs
│   ├── 18-failover-marker-load.sql    # RAC failover lab load
│   ├── run-failover-marker-load.sh
│   └── unlock-ordermgmt.sh         # Unlock ordermgmt (requires SYSDBA_PWD, NEW_ORDMGMT_PWD)
├── xstream-connector/              # Connector config
│   ├── README.md
│   ├── oracle-xstream-rac-docker.json.example   # copy to oracle-xstream-rac-docker.json (git-ignored)
│   ├── oracle-xstream-rac-docker-avro.json.example  # Avro mode (for the JDBC sink)
│   └── oracle-xstream-rac-connector.properties.example
├── monitoring/                     # Monitoring stack (optional)
│   ├── README.md
│   ├── jmx/                        # JMX Exporter configs (incl. connector task state, errors)
│   ├── oracle-exporter/            # XStream/RAC custom metrics for Oracle's exporter
│   ├── prometheus/                 # Prometheus config, alerts, recording rules, alert unit tests
│   ├── grafana/                    # Dashboards (Kafka Overview, CDC Operations) + provisioning
│   ├── docs/                       # GRAFANA-DASHBOARD-README, CDC-THROUGHPUT-METRICS
│   └── scripts/
├── downstream/                     # Optional: CDC consumer -> PostgreSQL (idempotent apply)
│   ├── README.md
│   ├── consumer/                   # cdc_to_postgres.py + Dockerfile (JSON mode)
│   ├── jdbc-sink/                  # PostgreSQL JDBC sink connector config (Avro mode)
│   └── sql/explore.sql
├── load-testing/                   # Kafka throughput load testing
│   ├── README.md
│   └── scripts/
├── troubleshooting/
│   └── TROUBLESHOOTING.md
├── screenshots/
│   ├── README.md
│   ├── grafana-cdc-overview.png
│   ├── oci-db-system-info.png         # OCI DB System (redacted)
│   └── oci-db-system-nodes.png       # OCI RAC nodes (redacted)
└── docs/
    ├── GETTING-STARTED.md         # Spin up the lab from scratch
    ├── ARCHITECTURE.md            # Diagram, Environment Overview, network
    ├── OCI-VM-SETUP.md            # VCN, subnet, VM, security rules
    ├── OCI-DB-SYSTEM-SETUP.md     # DB System config reference (masked screenshots)
    ├── VALIDATION.md              # RAC status check
    ├── IMPLEMENTATION-GUIDE.md
    ├── EXECUTION-GUIDE.md
    ├── DEMO.md
    ├── PERFORMANCE-OPTIMIZATION.md
    └── RAC-FAILOVER-LAB.md         # Instance failover / switchover exercises
```

---

## Validation

Before configuring the connector, verify Oracle RAC is healthy. See [docs/VALIDATION.md](docs/VALIDATION.md) for details.

**RAC status (run as `grid` on RAC node):**
```bash
# Script: https://github.com/guestart/Linux-Shell-Scripts/blob/master/check_rac_res/check_rac_res_status.sh
./check_rac_res_status.sh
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

Run the SQL scripts in [oracle-database/](oracle-database/) **in order** (01 → 14).

### Prerequisites

| Requirement | Check |
|-------------|-------|
| Oracle 19c/21c Enterprise/Standard | `SELECT * FROM v$version;` |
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
| 07–14 | See [oracle-database/README.md](oracle-database/README.md) | Verification, teardown, onboarding |

---

## Demo: End-to-End Flow

### 1. Insert Data into Oracle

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

### 2. Consume from Kafka (after 10–30 seconds)

```bash
docker exec kafka2 kafka-console-consumer \
  --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --topic racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS \
  --from-beginning --max-messages 5
```

Expected: Debezium JSON with `"op":"c"` (create/INSERT), `"after"` with row data.

---

## RAC Failover Lab

The main reason to run CDC on RAC is that it survives instance loss. [docs/RAC-FAILOVER-LAB.md](docs/RAC-FAILOVER-LAB.md) walks through four scenarios while numbered rows are inserted continuously:

| Scenario | Failure | What it proves |
|----------|---------|----------------|
| A | Planned queue relocation (`DBMS_AQADM.ALTER_QUEUE_TABLE`) | Controlled switchover for maintenance |
| B | `srvctl stop instance -stopoption abort` on the XStream instance | Capture and outbound move to the survivor; connector reconnects through SCAN |
| C | Stop one Kafka broker | RF=3 transport keeps working |
| D | Restart Kafka Connect | Resume from stored offsets, no re-snapshot |

```bash
ORDMGMT_PWD='<pwd>' ./oracle-database/run-failover-marker-load.sh abort1 3000 100   # load (auto-resumes)
./docker/scripts/verify-cdc-sequence.sh abort1 3000                                 # gaps / duplicates
```

Pass criterion: **zero gaps**. Duplicates are expected with at-least-once delivery.

---

## Downstream Example (PostgreSQL)

[downstream/](downstream/README.md) completes the pipeline into **PostgreSQL** (a container on the connector VM) in one of two ways:

- **JDBC sink connector** (Debezium JDBC sink in the same Connect worker, Avro mode): typed tables per source table, upserts and deletes, tables created automatically. Deploy with `./docker/scripts/deploy-jdbc-sink.sh`.
- **Python consumer** (JSON mode, default): a small, readable program that maintains a `cdc_current` table and a `cdc_events` change log, showing idempotent writes, SCN ordering and commit-after-write offsets.

An XStream outbound server serves one client, so the source runs in either JSON or Avro mode. See the [comparison](downstream/README.md).

```bash
./docker/scripts/start-downstream.sh
docker exec -i postgres psql -U cdc -d cdc < downstream/sql/explore.sql
```

---

## Screenshots

### Operations dashboard during a RAC failover

![Oracle XStream CDC - Operations dashboard during a RAC instance failover](screenshots/grafana-cdc-operations-overview.png)

*Simulated data, rendered with the real dashboard, recording rules and Prometheus/Grafana versions from this repo. Scenario: steady load, the RAC instance running XStream is aborted at 16:00, XStream moves to instance 2, the connector task fails and is restarted, the backlog catches up at ~2.3K/s, and p95 latency spikes then recovers. Heavy-load test at 16:20. Red dashed line = XStream failover annotation; shaded band = critical alerts firing.* Full dashboard, including the RAC/failover and errors rows: [screenshots/grafana-cdc-operations-failover.png](screenshots/grafana-cdc-operations-failover.png). How to read it: [OPERATIONAL-MONITORING.md](monitoring/docs/OPERATIONAL-MONITORING.md#o4-rac-failover-detection).

### Kafka Overview dashboard (reference environment)

![Oracle XStream CDC - Grafana Kafka Overview](screenshots/grafana-cdc-overview.png)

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

### RAC Validation

To verify RAC cluster health (run as `grid` user on a RAC node):

```bash
# Use script from: https://github.com/guestart/Linux-Shell-Scripts/blob/master/check_rac_res/check_rac_res_status.sh
./check_rac_res_status.sh
```

**Expected output:** Node list, ASM UP, diskgroups MOUNTED, VIP/SCAN/Listener RUNNING. If any component shows DOWN, fix RAC before proceeding.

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
| Connector VM | Oracle Linux 9, 4+ OCPUs, 16+ GB RAM |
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

## About the Screenshot

The screenshot above shows the **Oracle XStream CDC – Kafka Overview** Grafana dashboard in action. It captures real-time performance metrics for the CDC pipeline streaming changes from Oracle RAC to Kafka.

**What it shows:** Time-series panels for system health (kafka-exporter, Prometheus, schema-registry), topic partitions, Kafka throughput (messages/sec), Oracle XStream CDC throughput from RAC, and the Oracle XStream Connector throughput (records/sec). The synchronized spikes around 22:30 demonstrate successful end-to-end flow after a heavy-load insert test.

**Key features visible:**
- **Kafka Throughput** and **Oracle XStream CDC Throughput** show message rate into CDC topics.
- **Oracle XStream Connector Throughput** shows records/sec (validated **>10K records/sec** on 500K-row load with optimizations).
- **Topic Partitions** and **Connector Rate (current)** panels help monitor steady-state vs. burst activity.

**Context:** This dashboard is part of the optional monitoring stack (see [monitoring/README.md](monitoring/README.md)). Run the heavy-load script (`oracle-database/run-generate-heavy-cdc-load.sh 500000`) to generate throughput spikes. See [docs/PERFORMANCE-OPTIMIZATION.md](docs/PERFORMANCE-OPTIMIZATION.md) for tuning and validated results.

---

## References

- [Confluent Oracle XStream CDC Connector](https://docs.confluent.io/kafka-connectors/oracle-xstream-cdc-source/current/overview.html)
- [Oracle XStream Out Configuration](https://docs.oracle.com/en/database/oracle/oracle-database/19/xstrm/configuring-xstream-out.html)
