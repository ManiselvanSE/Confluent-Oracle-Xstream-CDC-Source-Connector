# RAC Failover Lab: Proving CDC Survives Instance Loss

This lab shows the main reason to run CDC on **RAC**: when the database instance running XStream goes away, capture can continue on a surviving instance, the connector reconnects through SCAN, and **no committed change is lost**. It also shows, honestly, which parts recover automatically and which need an operator.

You will run a steady stream of numbered inserts, cause failures while it runs, and then check Kafka for **gaps** (lost changes) and **duplicates** (redelivered changes).

> **Validated on a real 2-node RAC** (OCI Base Database Service, 19c, Dec 2026); see the [reference results](#reference-results) and [REFERENCE-DEPLOYMENT.md](REFERENCE-DEPLOYMENT.md). All four scenarios: **0 gaps**. Planned relocation, broker loss and Connect restart recovered automatically; the **unplanned instance abort needed three manual steps**. Run these only in a non-production environment.

---

## 1. How XStream behaves on RAC

```
                 SCAN (racdb-scan...:1521)
                         │  service SYS$SYS.Q$_XOUT_n...  (runs only where the queue lives)
         ┌───────────────┴───────────────┐
   ┌─────▼──────┐                  ┌──────▼─────┐
   │ Instance 1 │                  │ Instance 2 │
   │  queue ★   │  ── failover ──► │  queue ★   │
   │  capture   │                  │  capture   │
   │  outbound  │                  │  outbound  │
   └────────────┘                  └────────────┘
          redo from ALL instances is mined by the single capture process
```

| Concept | What it means for CDC |
|---------|------------------------|
| **Queue ownership** | The XStream queue is owned by one instance at a time (`DBA_QUEUE_TABLES.OWNER_INSTANCE`). Capture and the outbound server run there. |
| **Queue service** | Oracle creates a service for the queue (`SYS$SYS.Q$_XOUT_*`) that runs only on the owning instance. The connector's `database.service.name` points to it, so SCAN always routes the connector to the right instance. |
| **Ownership moves** | On a planned move (`DBMS_AQADM.ALTER_QUEUE_TABLE`) capture and outbound restart on the new owner within seconds. On an **unplanned** instance failure Oracle should transfer ownership to a surviving instance, but in the reference run it did **not** within 8+ minutes; see [scenario B](#scenario-b-unplanned-failure-abort-the-owning-instance). |
| **All threads are captured** | One capture process mines redo from **every** RAC thread, so changes committed on any instance reach Kafka. |
| **Restart position** | The connector stores its position in Kafka Connect offsets and resumes from it. Changes after the last committed offset can be **delivered again** (at-least-once delivery). |

Setup already in this repo: `06-create-outbound-ordermgmt.sql` sets the capture parameter `use_rac_service = Y`, so capture is tied to the queue's service and moves with it.

---

## 2. Tools for this lab

| Tool | Where it runs | Purpose |
|------|---------------|---------|
| [`oracle-database/17-rac-xstream-placement.sql`](../oracle-database/17-rac-xstream-placement.sql) | SQL*Plus, CDB as SYSDBA | Shows which instance owns the queue and runs capture, outbound and the service |
| [`oracle-database/run-failover-marker-load.sh`](../oracle-database/run-failover-marker-load.sh) | Any host with SQL*Plus | Commits rows `FO-<run>-00000001…N` into `MTX_TRANSACTION_ITEMS`; reconnects and resumes automatically if its session dies |
| [`docker/scripts/verify-cdc-sequence.sh`](../docker/scripts/verify-cdc-sequence.sh) | Connector VM | Reads the CDC topic and reports gaps, duplicates and which instance inserted each row |
| Grafana **Oracle XStream CDC - Operations** dashboard (optional) | Browser | Failover annotations, owner-instance timeline, capture vs connector recovery. Alerts `XStreamFailoverDetected` / `RACInstanceDown` fire. See [OPERATIONAL-MONITORING.md](../monitoring/docs/OPERATIONAL-MONITORING.md#o4-rac-failover-detection) |

Before you start:

```bash
# Pipeline healthy?
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq '.connector.state, .tasks[].state'

# Where is XStream running now? (record the OWNER_INSTANCE)
sqlplus sys/'<pwd>'@//racdb-scan.<subnet>.<vcn>.oraclevcn.com:1521/<cdb-service> as sysdba @oracle-database/17-rac-xstream-placement.sql
```

Use **three terminals**: (1) marker load, (2) SQL*Plus for `17-rac-xstream-placement.sql`, (3) a DB node or connector VM to inject the failure.

---

## 3. Scenarios

Each scenario uses its own `run_id`, so results don't mix.

### Scenario A: Planned switchover (relocate the queue)

*Shows:* a controlled move of XStream to the other instance, as you would do before node maintenance.

1. Start the load (about 5 minutes at 10 rows/s):
   ```bash
   cd oracle-database
   ORDMGMT_PWD='<pwd>' ./run-failover-marker-load.sh planned1 3000 100
   ```
2. After about 1 minute, move queue ownership to the other instance. Use the queue table and instance numbers from `17-rac-xstream-placement.sql` section 2, connected to the CDB as SYSDBA:
   ```sql
   BEGIN
     DBMS_AQADM.ALTER_QUEUE_TABLE(
       queue_table        => '<QUEUE_OWNER>.<QUEUE_TABLE>',
       primary_instance   => 2,     -- the instance that does NOT own it now
       secondary_instance => 1);
   END;
   /
   ```
3. Re-run `17-rac-xstream-placement.sql` every 15–30 s until `OWNER_INSTANCE`, capture, outbound and the `XOUT` service all show the new instance.
4. Watch the connector (`curl …/status`). It usually reconnects by itself; see [Recovering the connector](#4-recovering-the-connector) if a task shows `FAILED`.
5. When the load finishes, verify:
   ```bash
   ./docker/scripts/verify-cdc-sequence.sh planned1 3000
   ```

**Expected:** `Missing (gaps): 0`. Possibly a few duplicates around the switchover time.

> To return to the original layout, run step 2 again with the instance numbers swapped. Setting `primary_instance` also controls where ownership goes back to after the original instance recovers.

### Scenario B: Unplanned failure (abort the owning instance)

*Shows:* the real HA case: the instance running XStream crashes.

1. Start the load: `ORDMGMT_PWD='<pwd>' ./run-failover-marker-load.sh abort1 3000 100`
2. On a DB node, as the `oracle` user (`ssh opc@<node>` then `sudo su - oracle`), abort the instance that **owns the queue**:
   ```bash
   srvctl status database -db <db_unique_name>
   srvctl stop instance -db <db_unique_name> -instance <owning_instance_name> -stopoption abort -force
   ```
   `-force` is required on OCI DB Systems because the PDB's managed service runs on the instance (`CRS-2974` without it).
   *Alternative:* OCI Console → DB System → Nodes → node ⋮ → **Reboot**. This tests the node failing as a whole.
3. **What happened in the reference run** (and what to watch for):
   - Sessions on the aborted instance are cut; the marker load is designed to reconnect through SCAN if it was connected there (not exercised in the reference run: its session was on the surviving instance).
   - The queue *service* moved to the survivor, but **`OWNER_INSTANCE` stayed on the dead instance**, capture ran nowhere, outbound/apply `XOUT` became **DISABLED**, and the connector task went **FAILED** (`OCI-03113`). It stayed that way for 8+ minutes.
   - The alerts fired as designed: `RACInstanceDown`, `CDCConnectorTaskFailed`, `XStreamComponentDisabled`, `XStreamCaptureNotRunning`, `XStreamOutboundNotAttached`.
4. **Recover** (the [runbook](../monitoring/docs/OPERATIONAL-MONITORING.md#alert-runbook) steps; about 1 minute once started):
   ```bash
   # a) start capture/apply if disabled
   sqlplus ... as sysdba @oracle-database/09-check-and-start-xstream.sql
   # b) move queue ownership to a surviving instance (here: 1); queue table name from 17-rac-xstream-placement.sql
   cat > /tmp/move_queue.sql <<'SQL'
   BEGIN DBMS_AQADM.ALTER_QUEUE_TABLE(queue_table => '<QUEUE_OWNER>.<QUEUE_TABLE>', primary_instance => 1, secondary_instance => 0); END;
   /
   exit
   SQL
   sqlplus ... as sysdba @/tmp/move_queue.sql
   # c) restart the failed connector task
   curl -s -X POST "http://localhost:8083/connectors/<connector>/restart?includeTasks=true&onlyFailed=true"
   ```
   In the reference run capture was running on instance 1 15 s after step b, and the connector was attached and RUNNING 15 s after step c. Capture then caught up from redo.
5. Bring the instance back: `srvctl start instance -db <db_unique_name> -instance <owning_instance_name>`. Reset preferences if you set them: `ALTER_QUEUE_TABLE(..., primary_instance => 0, secondary_instance => 0)`.
6. Verify: `./docker/scripts/verify-cdc-sequence.sh abort1 3000` (`FORMAT=avro` in Avro mode).

**Expected:** `Missing (gaps): 0`, even with a long capture outage: XStream keeps every change in redo until capture resumes. **Plan for operator action** (or automation of steps a–c) on unplanned instance loss rather than assuming hands-off failover. Some duplicates are normal.

### Scenario C: Kafka broker failure

*Shows:* the Kafka side of HA: replication factor 3 with one broker down.

1. Start the load: `ORDMGMT_PWD='<pwd>' ./run-failover-marker-load.sh broker1 3000 100`
2. On the connector VM: `docker stop kafka2`, wait 2 minutes, then `docker start kafka2`.
3. Check under-replicated partitions during the outage (Grafana, or `kafka-topics --describe --under-replicated-partitions`).
4. Verify: `./docker/scripts/verify-cdc-sequence.sh broker1 3000` (the script uses any running broker).

**Expected:** no gaps; producers and the connector continue on the remaining brokers.

### Scenario D: Connector / Connect worker restart

*Shows:* offset-based resume. The connector continues from where it stopped and doesn't re-snapshot.

1. Start the load: `ORDMGMT_PWD='<pwd>' ./run-failover-marker-load.sh connect1 3000 100`
2. `docker restart connect` (or `docker stop connect`, wait 2 minutes, `docker start connect`, to build up a backlog).
3. Verify: `./docker/scripts/verify-cdc-sequence.sh connect1 3000`

**Expected:** no gaps. Changes made while Connect was down are delivered after it comes back, because XStream keeps them until the connector confirms them. Duplicates are possible for the records between the last committed offset and the restart.

> The Connect worker here is a **single** container, so it is the one component without automatic failover. In production, run 2 or more Connect workers in the same group so tasks move to another worker automatically.

---

## 4. Recovering the connector

After a database failover the connector task may reconnect on its own, or it may stop with `FAILED`. Check and restart:

```bash
curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq .

# Restart only failed instances (Kafka Connect 3.0+ / Confluent Platform 7.x)
curl -s -X POST "http://localhost:8083/connectors/oracle-xstream-rac-connector/restart?includeTasks=true&onlyFailed=true"

docker logs --since 10m connect 2>&1 | grep -iE 'xstream|ORA-|reconnect|exception' | tail -40
```

| Symptom after failover | Likely cause | Fix |
|------------------------|--------------|-----|
| `ORA-12514` (listener does not know of service) | Queue service still moving between instances | Wait for `17-rac-xstream-placement.sql` section 6 to show the service, then restart the task |
| `ORA-03113` / `ORA-03135` in task trace | Connection was on the aborted instance | Restart the task; it reconnects through SCAN |
| Task `RUNNING` but no new records | Outbound server not attached or capture not running | Section 5 of `17-…sql` empty → run `09-check-and-start-xstream.sql`, restart task |
| Capture `ENABLED` but state shows waiting for redo | Instance just restarted or archived logs not reachable | Wait; check alert log and that archive logs are on shared storage (ASM) |

For production, put the restart check in automation (or your monitoring alerts on `connector_status != RUNNING`) instead of doing it by hand.

---

## 5. Record your results

| Scenario | Date | Failure injected at | Connector paused (s, from dashboard) | Rows expected | Gaps | Duplicates | Manual restart needed? | Notes |
|----------|------|---------------------|----------------------|---------------|------|------------|------------------------|-------|
| A planned | | | | 3000 | | | | |
| B abort | | | | 3000 | | | | |
| C broker | | | | 3000 | | | | |
| D connect | | | | 3000 | | | | |

### Reference results

2-node RAC (VM.Standard.E5.Flex, 19c EE-EP), connector VM 4 OCPU / 32 GB, Avro mode with the PostgreSQL JDBC sink applying in parallel; 3000 marker rows at 10/s per scenario.

| Scenario | Failure | Connector | Gaps | Duplicates | PostgreSQL rows | Manual steps | Alerts fired |
|----------|---------|-----------|------|------------|-----------------|--------------|--------------|
| A planned | Queue relocated 1 → 2 | Re-attached on instance 2 in ~30 s, task never left RUNNING | 0 | 0 | 3000 | none | `XStreamFailoverDetected` |
| B abort | Owning instance aborted | Task FAILED (`OCI-03113`) | 0 | 0 | 3000 | start apply (09), move queue ownership, restart task | `RACInstanceDown`, `CDCConnectorTaskFailed`, `XStreamComponentDisabled`, `XStreamCaptureNotRunning`, `XStreamOutboundNotAttached` |
| C broker | kafka2 stopped 105 s | Both tasks stayed RUNNING | 0 | 0 | 3000 | none | `KafkaBrokerDown`, `KafkaBrokerCountLow` (~1 min later) |
| D connect | Connect stopped 2 min | Resumed from stored `lcr_position`, RUNNING 45 s after start | 0 | 0 | 3000 | none | `KafkaConnectDown` |

Dashboard during scenario B: [screenshots/grafana-cdc-operations-failover.png](../screenshots/grafana-cdc-operations-failover.png); load test plus A, C, D: [screenshots/grafana-cdc-operations-load-and-failovers.png](../screenshots/grafana-cdc-operations-load-and-failovers.png).

**Pass criteria:** zero gaps in every scenario. Duplicates are acceptable with at-least-once delivery; the [downstream example](../downstream/README.md) shows how to make consumers idempotent so duplicates don't matter.

---

## 6. Clean up

```sql
-- As ordermgmt in the PDB: remove failover marker rows (also produces delete events in Kafka)
DELETE FROM ordermgmt.mtx_transaction_items WHERE unique_seq_number LIKE 'FO-%';
COMMIT;
```

## 7. What to take away

- **RAC gives CDC high availability at the source, with one caveat.** XStream moves with queue ownership and SCAN routes the connector to it; a planned move is hands-off, but an unplanned instance loss needed operator steps in the reference run. Alert on it and script the recovery.
- **The guarantee is "no loss, possible duplicates".** Design downstream systems to apply changes idempotently (upsert by primary key, ignore older SCNs).
- **Watch the whole chain.** Source HA (RAC), transport HA (3 brokers, RF 3) and processing HA (more than one Connect worker) are separate; this lab has the first two built in and shows the gap in the third.

References: [Oracle XStream Out on Oracle RAC](https://docs.oracle.com/en/database/oracle/oracle-database/19/xstrm/xstream-out-concepts.html), [Confluent Oracle XStream CDC connector](https://docs.confluent.io/kafka-connectors/oracle-xstream-cdc-source/current/overview.html).
