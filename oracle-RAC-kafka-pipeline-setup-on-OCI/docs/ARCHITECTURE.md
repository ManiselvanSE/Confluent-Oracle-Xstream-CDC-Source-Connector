# Oracle RAC on OCI → Kafka XStream CDC Pipeline – Architecture

**Cloud provider:** Oracle Cloud Infrastructure (OCI). All infrastructure in this guide runs on OCI unless explicitly stated.

---

## Architecture Diagram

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

### How XStream runs on RAC

| Concept | Detail |
|---------|--------|
| **Queue owner** | The XStream queue is owned by one instance at a time (`DBA_QUEUE_TABLES.OWNER_INSTANCE`). Capture `CONFLUENT_XOUT1` and outbound server `XOUT` run there. |
| **All redo threads** | The single capture process mines redo from every RAC thread, so DML committed on any instance is captured. |
| **Queue service** | Oracle runs `SYS$<queue_owner>.Q$_XOUT_*` (e.g. `SYS$C##XSTRMADMIN.Q$_XOUT_1…` when 06 runs as `c##xstrmadmin`) only on the owner instance. The connector's `database.service.name` points to it, so SCAN always routes the connector to the right instance. |
| **Failover** | **Planned** (`DBMS_AQADM.ALTER_QUEUE_TABLE`): capture and outbound restart on the new owner within seconds and the connector re-attaches through SCAN on its own. **Unplanned** (instance crash): in the reference run ownership stayed on the dead instance; recovery took three operator steps (start apply with `09`, move ownership, restart the connector task) with zero data lost. Check placement with [`17-rac-xstream-placement.sql`](../oracle-database/17-rac-xstream-placement.sql); details in [RAC-FAILOVER-LAB.md](RAC-FAILOVER-LAB.md#scenario-b-unplanned-failure-abort-the-owning-instance). |

### Editable Diagram Description (Lucidchart / Draw.io)

| Component | Type | Location | Notes |
|-----------|------|----------|-------|
| **Oracle RAC** | OCI Base Database Service, VM DB System, 2 nodes | VCN, DB subnet | RAC on Base Database Service requires Enterprise Edition Extreme Performance. Exadata Database Service also works. |
| **RAC instance 1 / 2** | Database instances | DB nodes | One owns the XStream queue (capture + outbound); the other can take ownership (automatic for planned moves, operator step after a crash) |
| **SCAN listener** | Oracle Grid Infrastructure | DB subnet | Entry point on 1521; routes the XStream queue service to the owner instance |
| **Connector VM** | OCI Compute (Oracle Linux 9) | VCN, VM subnet | Docker host; Oracle Instant Client mounted into Connect (OCI thick driver) |
| **Kafka Connect** | Container | Connector VM | Oracle XStream CDC Source connector, plus the optional PostgreSQL JDBC sink; **single worker** (not HA in this lab) |
| **Kafka** | 3 containers, KRaft | Connector VM | RF 3; topics `racdb.ORDERMGMT.<TABLE>` |
| **Schema Registry** | Container | Connector VM | Used in Avro mode (JDBC sink path); idle with the default JSON converter |
| **PostgreSQL** | Container (optional) | Connector VM | Downstream target, port 5432 bound to localhost ([downstream/](../downstream/README.md)) |
| **PostgreSQL JDBC sink** | Connector in Kafka Connect (optional) | Connector VM | Debezium JDBC sink, Avro mode: typed tables, upserts, deletes |
| **cdc-consumer** | Container (optional) | Connector VM | Python consumer, JSON mode: current state + change log |
| **Prometheus, Grafana, JMX / Kafka exporters** | Containers (optional) | Connector VM | [monitoring/](../monitoring/README.md) |
| **Oracle exporter** | Container (optional) | Connector VM | Read-only `c##cdc_monitor` connection to the RAC CDB on 1521 |
| **Admin workstation / Bastion** | — | Outside or public subnet | SSH to the VM; UIs via SSH tunnel |

---

## Environment Overview

| Item | Value |
|------|-------|
| **Cloud provider** | Oracle Cloud Infrastructure (OCI) |
| **Region** | e.g. `ap-mumbai-1`, `us-phoenix-1` (set per deployment) |
| **Connector VM shape** | 4 OCPU / 32 GB (reference run, VM.Optimized3.Flex); 16 GB is enough without monitoring and downstream. The monitoring stack gives Connect a 4 GB heap (6 GB limit). |
| **VM OS** | Oracle Linux 9 (recommended) or RHEL 9 |
| **Oracle RAC** | OCI Base Database Service VM DB System, 2-node RAC, 19c or 21c, Enterprise Edition Extreme Performance (reference: VM.Standard.E5.Flex, 19.33) |
| **Kafka** | Apache Kafka 3.9 (Confluent Platform 7.9) in Docker, KRaft, 3 brokers |
| **Connector** | Confluent Oracle XStream CDC Source connector, 1 task, JSON output |

---

## Network Components

```
VCN (e.g. 10.0.0.0/16)
├── DB subnet                 Oracle RAC nodes + SCAN (racdb-scan.<subnet>.<vcn>.oraclevcn.com)
├── VM subnet (or same)       Connector VM
└── Public subnet (optional)  Bastion

Required ingress
├── DB subnet   1521/tcp  from the VM subnet  (connector, SQL*Plus, Oracle exporter)
└── VM          22/tcp    from your admin IP or Bastion only

Not opened by default (bound or advertised for local use only)
├── 9092/9094/9095  Kafka (advertised as localhost; PLAINTEXT)
├── 8083            Kafka Connect REST (no authentication)
├── 3000 / 9090     Grafana / Prometheus
└── 5432 / 9161     PostgreSQL / Oracle exporter (bound to 127.0.0.1)
```

**Access the UIs** through an SSH tunnel, for example `ssh -i key.pem -L 3000:localhost:3000 -L 8083:localhost:8083 opc@<vm-ip>`.

**Serving consumers on other hosts:** set `PLAINTEXT_HOST` in `KAFKA_ADVERTISED_LISTENERS` (in `docker/docker-compose.yml`) to the VM's private IP or DNS name for each broker. Then open 9092/9094/9095 only to the consumer subnets, and add TLS and SASL before carrying anything beyond lab data.

---

## Prerequisites Checklist

- [ ] OCI tenancy with compute and database access
- [ ] Oracle RAC 19c/21c on OCI Base Database Service (EE Extreme Performance), ARCHIVELOG enabled
- [ ] XStream enabled (`enable_goldengate_replication=TRUE`)
- [ ] **Oracle GoldenGate license** for XStream use (Oracle licenses XStream through GoldenGate; confirm with your Oracle account team)
- [ ] Confluent Oracle XStream CDC connector license (30-day trial for POCs)
- [ ] Connector VM with Docker and Oracle Instant Client (Basic + SQL*Plus)
- [ ] Network path: Connector VM → RAC SCAN on 1521
