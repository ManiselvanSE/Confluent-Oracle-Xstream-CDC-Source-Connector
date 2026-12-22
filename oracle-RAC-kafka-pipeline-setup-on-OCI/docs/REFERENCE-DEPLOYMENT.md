# Reference Deployment: Real 2-Node RAC on OCI (Dec 2026)

End-to-end run of this lab on a real Oracle RAC, used to validate every use case and fix what didn't work. Environment-specific values (OCIDs, IPs, hostnames, tenancy and compartment names) are replaced with placeholders.

**Outcome:** the main path of every use case works on real RAC ([what wasn't tested](#not-tested-in-this-run)). 200K inserts reached Kafka about 13 s after the load started. All four failover scenarios finished with **0 gaps**. The unplanned instance abort needed **manual recovery**. The run found and fixed **12 defects** in the lab and **8 documentation gaps** (listed [below](#issues-found-and-fixed)).

---

## 1. Environment

| Item | Value |
|------|-------|
| Region | ap-mumbai-1 |
| Network | One VCN (/24) with one **private** subnet (/26) holding both the RAC and the connector VM; no public IPs |
| RAC | OCI Base Database Service VM DB System, **2 nodes**, VM.Standard.E5.Flex, 8 cores, Enterprise Edition Extreme Performance, Grid Infrastructure (ASM), 512 GB data / 256 GB recovery; **Oracle 19.33**; PDB `XSTRPDB` |
| Connector VM | VM.Optimized3.Flex, **4 OCPU / 32 GB** (resized from 1 OCPU / 14 GB), Oracle Linux 9.8, 500 GB boot volume |
| Software | Docker 29.10, Compose 5.8, Instant Client 19.30, Confluent Platform 7.9 (Kafka 3.9), Oracle XStream CDC Source connector 1.7.0, Debezium JDBC sink 3.1.2, Prometheus 2.47, Grafana 10.4.19, Oracle Observability Exporter 1.5.1, PostgreSQL 16 |
| Access | From a workstation through OCI Bastion (port-forwarding sessions); OCI CLI with browser session tokens |

## 2. OCI steps (private-subnet layout)

| # | Step | Command / action | Notes |
|---|------|------------------|-------|
| 1 | CLI auth | `oci session authenticate --region <region> --profile-name lab`, then `--profile lab --auth security_token` on each call | Token lasts 1 h and is refreshable (`oci session refresh`). **The expiry it prints is local time, not UTC.** Once it has expired, a browser login is needed again |
| 2 | Discovery (read-only) | `oci db system get`, `oci network subnet/route-table/security-list get`, gateways, bastions | Found: private subnet; default security list already allowed all TCP from the VCN (covers 22 and 1521); route table had only a service gateway |
| 3 | NAT gateway | `oci network nat-gateway create --vcn-id <vcn> --display-name lab-nat-gw` | Needed for GitHub, Docker Hub, Confluent Hub, Maven, PyPI (the service gateway only covers `dnf`) |
| 4 | Route rule | Add `0.0.0.0/0 → lab-nat-gw` to the subnet's route table, **keeping** the service-gateway rule (`oci network route-table update --route-rules file://rules.json --force`) | The RAC nodes share the table and also get outbound access |
| 5 | Bastion | `oci bastion bastion create --bastion-type STANDARD --target-subnet-id <subnet> --client-cidr-list '["<your-ip>/32"]' --name lab-bastion --max-session-ttl 10800` | Private endpoint lands in the subnet |
| 6 | Session | `oci bastion session create-port-forwarding --target-private-ip <vm-ip> --target-port 22 --session-ttl 10800 --ssh-public-key-file <key.pub>` | No Bastion agent plugin needed. **A new session can reject the key for up to a minute** after it shows ACTIVE |
| 7 | Tunnel | `ssh -i <key> -N -L 2222:<vm-ip>:22 -p 22 <session-ocid>@host.bastion.<region>.oci.oraclecloud.com`, then `ssh -i <key> -p 2222 opc@localhost` | DB nodes reached through the VM with `ProxyCommand` (key stays on the workstation) |
| 8 | VM resize | `oci compute instance update --shape-config '{"ocpus": 4, "memoryInGBs": 32}' --force` | Reboots the VM; installed software and images survive |
| 9 | DB System | Created in the Console (2 nodes, EE-EP, PDB `XSTRPDB`) | About 2.5 h to *Available*. **The SCAN listener answered on 1521 long before the database existed** |

## 3. VM and Oracle steps

1. `sudo /usr/libexec/oci-growfs -y`: root filesystem 30 GB → 483 GB.
2. `sudo dnf install -y git jq unzip libaio libnsl nmap-ncat`. **`libnsl` is required** for SQL*Plus on OL9.
3. Clone the collection repo and copy the lab folder; `sudo ./docker/scripts/install-docker.sh`, then log in again.
4. Instant Client 19.30 Basic + SQL*Plus into `/opt/oracle/instantclient/instantclient_19_30` (`ojdbc8.jar`, `xstreams.jar` present).
5. Secrets in `~/lab-secrets.env` (mode 600); SQL run through a small wrapper that substitutes `ACCEPT` prompts and masks secrets in output.
6. Oracle scripts `01, 02, 03, 04, 04b, 05, 12, 06` (06 as `c##xstrmadmin`, no SYSDBA), then `08`, `17`, `19`: all OK after the fixes below.
7. Queue service: `SYS$C##XSTRMADMIN.Q$_XOUT_1.0.<DB_NAME>.<domain>`.
8. `docker compose build` / `pull` for all overlays; start with `start-docker-cluster-with-monitoring.sh`; `precreate-topics.sh`; `deploy-connector.sh`.

## 4. Results

### Pipeline (JSON mode)

- Snapshot of 14 tables completed; *Attached to XStream outbound server xout*.
- INSERT / UPDATE / DELETE on `MTX_TRANSACTION_ITEMS` → `op=c/u/d` with correct before/after values and increasing SCNs, plus the tombstone after the delete.
- Connect internal topics created with RF 3.

### Throughput

| Test | Result |
|------|--------|
| 20,000 inserts | Committed in 0.5 s; all in Kafka within ~20 s |
| **200,000 inserts** | Committed in 5.6 s; **all in Kafka 13 s after the load started (~15K changes/s end to end)** |
| Python consumer → PostgreSQL | ~3.9K events/s; lag peaked at 176K; p95 end-to-end latency 55 s, then caught up |
| JDBC sink → PostgreSQL (Avro) | 220,002-row snapshot applied in **16 s (~14K rows/s)** |

The 1-minute rate panels smooth short bursts, so the per-hop peaks in Grafana read lower than these direct measurements.

### Monitoring

All Prometheus targets up, including the Oracle exporter. All 16 XStream/RAC series arrive on every scrape. Recording rules return real values: instance count, owner instance, capture latency, connector attached.

### Failover lab (Avro mode, JDBC sink in parallel, 3000 rows per scenario)

| Scenario | Gaps | Dups | Recovery | Alerts |
|----------|------|------|----------|--------|
| A planned relocation | 0 | 0 | Automatic: connector re-attached on the new owner in ~30 s | `XStreamFailoverDetected` |
| B instance abort | 0 | 0 | **Manual:** 09 (start apply) → move queue ownership → restart task. About 9 min outage until started; 30 s once started | `RACInstanceDown`, `CDCConnectorTaskFailed`, `XStreamComponentDisabled`, `XStreamCaptureNotRunning`, `XStreamOutboundNotAttached` |
| C broker loss (105 s) | 0 | 0 | Automatic | `KafkaBrokerDown`, `KafkaBrokerCountLow` |
| D Connect outage (2 min) | 0 | 0 | Automatic, resumed from stored `lcr_position` | `KafkaConnectDown` |

Details: [RAC-FAILOVER-LAB.md › Reference results](RAC-FAILOVER-LAB.md#reference-results). An unplanned **broker restart** during the run (issue 6 below) also lost nothing.

## Issues found and fixed

### Defects in the lab

| # | Component | Symptom | Fix |
|---|-----------|---------|-----|
| 1 | `docker-compose.monitoring.yml` | JMX agent in container-wide `KAFKA_OPTS` / `SCHEMA_REGISTRY_OPTS` → every Kafka CLI (healthcheck, `docker exec kafka-topics`) started the agent and crashed on the port; brokers unhealthy, kafka1 died at startup, Schema Registry timed out | Agent exported only for the server process via `command:` |
| 2 | `19-create-monitoring-user.sql` | Trailing comment after `;` → SQL*Plus silently dropped `GRANT SELECT_CATALOG_ROLE` | Comment moved above the statement |
| 3 | `xstream-metrics.toml` | Inline `--` comment inside two queries → `ORA-00923` (the exporter joins lines) | Comments removed from queries |
| 4 | `docker-compose.oracle-exporter.yml` | Default `maxIdleConns=0` → random `driver: bad connection` on every scrape | `DATABASE_MAXIDLECONNS` / `MAXOPENCONNS` = 10 |
| 5 | `enable-prometheus-target.sh` | Scrape file inherited a strict umask (Prometheus runs as `nobody` → permission denied); the failed reload (HTTP 500) was reported as success | `chmod 644`; reload status checked |
| 6 | `start-downstream.sh`, `start-oracle-exporter.sh` | Compose recreated kafka1 from the base definition (without the monitoring overlay) mid-run | `up --no-deps` |
| 7 | `CDCConnectorStalled` alert | Used *captured* (all redo changes scanned: 38,210) instead of *enqueued* (for the connector: 747) → false positives | `cdc:oracle_enqueue_rate:1m > 1` (ignores the measured ~2/min background trickle); dashboard hop 0/1 split |
| 8 | Debezium JDBC sink 2.7.4 | `NoSuchMethodError: InternalSinkRecord.originalRecord()` on Kafka 3.9 | Pinned 3.1.2 (matches the connector's bundled Debezium core) |
| 9 | Grafana 10.2.0 | Provisioned dashboards invisible to Viewer users (403) | Grafana 10.4.19; dashboards in a named folder |
| 10 | `02-enable-xstream.sql` | Verification query selected `INSTANCE_NAME` from `GV$PARAMETER` (`ORA-00904`) | `INST_ID` |
| 11 | Kafka Overview dashboard + `kafka-alerts.yml` | CPU and heap panels empty and the 4 CPU/heap alerts could never fire: queries used `jvm_os_ProcessCpuLoad` (exported lowercase) and `jvm_memory_heap_*` (rule never matched the composite attribute) | `jvm_os_processcpuload`, built-in `jvm_memory_bytes_used/max{area="heap"}`; unit-tested |
| 12 | Operations dashboard, connector-lag line | Assumed Debezium `debezium.oracle` MBeans; connector 1.7.0 exposes none, so the line is always empty | Documented as not available in 1.7.0; latency comes from Oracle capture/send and end-to-end metrics |

### Documentation gaps

1. `libnsl` package needed on Oracle Linux 9.
2. `oci-growfs` needed to use a larger boot volume.
3. OCI password policy needs **2+ special characters** (`_ # -`) and 2+ digits (`ORA-20000` otherwise).
4. `ACCEPT` prompts can't be fed through a pipe; automation must substitute `DEFINE`.
5. Queue service name depends on who ran `06` (`SYS$C##XSTRMADMIN…` vs `SYS$SYS…`).
6. `srvctl stop instance` needs `-force` on OCI DB Systems.
7. **Unplanned instance loss didn't fail XStream over automatically**; the recovery steps are now in the failover lab and runbook.
8. Private-subnet deployment path (NAT gateway, Bastion, Cloud Shell) and the bastion/session-token timing quirks.

## Clean redeploy from `main` (same day, after all fixes)

To prove the committed files work together, the stack was removed (containers and volumes), XStream was dropped and recreated with the repo's scripts, and the lab was redeployed from a **fresh clone of `main`** following the README Quick Start:

| Step | Result |
|------|--------|
| `10-teardown-xstream-outbound.sql` → `06` → `08` | OK; Oracle placed the new queue on instance 2 with a new service name (`…Q$_XOUT_65…`), which the A2 lookup picked up |
| B5–B9 (`.env` and connector config from templates, `start-docker-cluster-with-monitoring.sh`, `precreate-topics.sh`, `deploy-connector.sh`) | First try: all 8 containers healthy, snapshot completed, connector attached and RUNNING |
| README demo INSERT | Arrived as `op=c`. The demo's old consumer command (`--from-beginning --max-messages 5`) showed only older snapshot rows on a non-empty table → **demo rewritten** to start the consumer first, new events only |
| `start-oracle-exporter.sh`, `start-downstream.sh` | Both registered with Prometheus (reload 200); kafka1 **not** recreated; 9/9 targets up; all XStream/RAC metrics present; 0 alerts firing; PostgreSQL applied 232,020 rows |
| Grafana as a Viewer | Both dashboards return 200 (fix confirmed on a fresh volume) |
| Downstream Option B (Avro source + JDBC sink) | Both RUNNING; snapshot applied; insert → update → delete reflected in the typed table |

## Not tested in this run

| Area | What wasn't covered |
|------|---------------------|
| Getting Started Console steps | The VCN already existed and the DB System was created separately; the VCN wizard and the public-subnet VM path weren't exercised |
| Failover in JSON mode | All four scenarios ran in Avro mode; the Python consumer under failover and switching JSON ↔ Avro (one outbound server, different stored positions) weren't tested |
| Marker-load reconnect | In scenario B the load's session was on the surviving instance, so the script's reconnect-after-session-loss path didn't run |
| Non-monitoring start | `start-docker-cluster.sh` without the monitoring overlay |
| Teardown | Terminating OCI resources (`10-teardown-xstream-outbound.sql` and `docker compose down -v` were exercised in the clean redeploy) |
| Secondary scripts (several now in `archive/`) | `07`, `11`/`13` onboarding, `unlock-ordermgmt.sh`, `run-generate-cdc-throughput.sh`, `load-testing/` step tests, `increase-rf-to-3.sh` (tested on a local 3-broker cluster only), the `DEMO.md` walkthrough, the Kafka Overview dashboard |
| Alerts not triggered | `CDCConnectorRecordErrors`, `CDCConnectorOffsetCommitFailing`, `CDCConsumerLagGrowing`, `CDCDownstreamConsumerStuck`, `OracleExporterDown`, `KafkaUnderReplicatedPartitions`, `XStreamCaptureLatencyHigh` (logic covered by `promtool` tests only where listed in `monitoring/prometheus/tests/`) |

## Screenshots

- Load test and failovers A, C, D: [grafana-cdc-operations-load-and-failovers.png](../screenshots/grafana-cdc-operations-load-and-failovers.png)
- Unplanned instance abort (B): [grafana-cdc-operations-failover.png](../screenshots/grafana-cdc-operations-failover.png)
