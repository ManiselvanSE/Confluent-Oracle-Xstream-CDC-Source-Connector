# Getting Started: Spin Up the Lab from Scratch

This page takes you from an empty OCI compartment to a running Oracle RAC → Kafka CDC pipeline. It then points you to the things worth exploring (live demo, monitoring, RAC failover, downstream apply) and finishes with tear-down so you stop paying.

**At the end you will have:**

- A 2-node Oracle RAC database on OCI with XStream Out configured for the sample `ORDERMGMT` schema
- A connector VM running a 3-broker Kafka cluster, Kafka Connect with the Confluent Oracle XStream CDC connector, and Schema Registry
- Every insert, update and delete in `ORDERMGMT` arriving as an event in `racdb.ORDERMGMT.*` Kafka topics
- Optionally: Prometheus and Grafana operational dashboards, a PostgreSQL copy kept in sync, and a failover exercise

> **Cost:** the RAC DB System (Enterprise Edition Extreme Performance, 2 nodes) is the main cost and is billed for as long as it exists. Plan the lab, run it, and [tear it down](#phase-9-tear-down) the same day or week.

---

## Contents

- [Phases and time](#phases-and-time)
- [Prerequisites](#prerequisites)
- [Components](#components)
- [Values worksheet](#values-worksheet)
- [Phase 1: Network](#phase-1-network)
- [Phase 2: Oracle RAC DB System](#phase-2-oracle-rac-db-system)
- [Phase 3: Connector VM](#phase-3-connector-vm)
- [Phase 4: Configure Oracle for XStream](#phase-4-configure-oracle-for-xstream)
- [Phase 5: Start the pipeline](#phase-5-start-the-pipeline)
- [Phase 6: Verify end to end](#phase-6-verify-end-to-end)
- [Phase 7: Explore](#phase-7-explore)
- [Phase 8: Day-2 basics](#phase-8-day-2-basics)
- [Phase 9: Tear down](#phase-9-tear-down)
- [If something goes wrong](#if-something-goes-wrong)

---

## Phases and time

| Phase | What | Hands-on | Wait | Checkpoint |
|-------|------|----------|------|------------|
| 1 | Network: VCN, subnets, security rules | 15 min | — | Subnets exist; 1521 open from the VCN |
| 2 | Oracle RAC DB System | 15 min | **2–3 h** provisioning | DB System *Available*, 2 nodes |
| 3 | Connector VM: Docker, Instant Client, project | 30 min (run during phase 2's wait) | — | `sqlplus` reaches the RAC CDB |
| 4 | Configure Oracle for XStream (SQL scripts) | 20 min | — | Outbound server `XOUT` exists, capture ENABLED |
| 5 | Start Kafka + Connect, deploy the connector | 20 min | ~5 min snapshot | Connector RUNNING, topics populated |
| 6 | Verify end to end | 10 min | — | Your insert appears in Kafka |
| 7 | Explore (demo, monitoring, failover, downstream, load) | as long as you like | — | — |
| 9 | Tear down | 15 min | ~30 min termination | Nothing left billing |

**Total:** about half a day, most of it waiting for the DB System.

---

## Prerequisites

### Accounts and licenses

| Item | Why | Notes |
|------|-----|-------|
| **OCI tenancy** with a compartment you can use | Hosts everything | Your user needs the IAM permissions below |
| **Oracle Database licensing** | RAC on Base Database Service needs Enterprise Edition Extreme Performance | Choose *License included* when creating the DB System, or *BYOL* if you have licenses |
| **Oracle GoldenGate license** | Oracle licenses XStream through GoldenGate | Confirm with your Oracle account team, especially before production |
| **Confluent license** for the Oracle XStream CDC Source connector | Premium connector | Runs in **30-day trial** mode without a license key, enough for this lab |

### OCI permissions and limits

A tenancy administrator can grant these to your group (replace the names):

```
Allow group <cdc-lab-group> to manage virtual-network-family in compartment <cdc-lab>
Allow group <cdc-lab-group> to manage instance-family        in compartment <cdc-lab>
Allow group <cdc-lab-group> to manage database-family        in compartment <cdc-lab>
Allow group <cdc-lab-group> to manage volume-family          in compartment <cdc-lab>
```

Check **Governance → Limits, Quotas and Usage** for enough capacity in your region: about 8 cores for the DB System shape (reference: VM.Standard.E5.Flex, 8 cores across 2 nodes), 4 OCPUs for the VM, and storage for one DB System.

### On your workstation

| Tool | Used for |
|------|----------|
| Web browser | OCI Console, Grafana (through an SSH tunnel) |
| SSH client and an SSH key pair | Logging in to the VM (and DB nodes, if needed) |
| `scp` | Copying the Oracle Instant Client zips to the VM, if you download them on your workstation |
| *Optional:* OCI CLI | Scripting the infrastructure (CLI examples in [Phase 1 › private subnet option](#option-everything-in-one-private-subnet-tested-reference-layout)) |

### Skills that help

Basic OCI Console navigation, Linux shell, and SQL*Plus. No prior Kafka or XStream experience is needed; every step is spelled out.

---

## Components

| Component | Where it runs | Version used | Required? | Purpose |
|-----------|---------------|--------------|-----------|---------|
| Oracle RAC (2 instances, ASM) | OCI Base Database Service VM DB System | 19c (21c also works) | **Required** | Source database; XStream Out |
| XStream Out (capture `CONFLUENT_XOUT1`, outbound server `XOUT`) | Inside RAC | — | **Required** | Streams changes (LCRs) to the connector |
| Connector VM | OCI Compute, Oracle Linux 9 | 4 OCPU / 32 GB (reference: VM.Optimized3.Flex) | **Required** | Docker host |
| Docker Engine + Compose plugin | Connector VM | Current | **Required** | Runs everything below |
| Oracle Instant Client (Basic + SQL*Plus) | Connector VM | 19.x | **Required** | OCI driver for the connector; SQL*Plus for the setup scripts |
| Kafka brokers ×3 (KRaft) | Docker | Confluent Platform 7.9 (Kafka 3.9) | **Required** | Stores CDC topics (RF 3) |
| Kafka Connect + Oracle XStream CDC Source connector | Docker | CP 7.9 + connector from Confluent Hub | **Required** | Reads XStream, writes Kafka |
| Schema Registry | Docker | CP 7.9 | Deployed by default | Used in Avro mode (JDBC sink path) |
| Prometheus, Grafana, JMX exporters, Kafka Exporter | Docker | Prometheus 2.47, Grafana 10.4 | Optional | Dashboards and alerts ([monitoring/](../monitoring/README.md)) |
| Oracle Database Observability Exporter | Docker | 1.5.1 | Optional | XStream/RAC metrics: capture state, failover detection |
| PostgreSQL | Docker | PostgreSQL 16 | Optional | Downstream target ([downstream/](../downstream/README.md)) |
| Debezium JDBC sink connector | Kafka Connect (installed in the image) | 3.1.2 | Optional | Writes typed PostgreSQL tables (Avro mode) |
| `cdc-consumer` | Docker | Python 3.12 | Optional | Python apply example (JSON mode) |

---

## Values worksheet

Write these down as you go; later phases need them.

| Value | Example | Where you get it | Used in |
|-------|---------|------------------|---------|
| VCN CIDR | `10.0.0.0/16` | Phase 1 | Security rules |
| SCAN hostname | `racdb-scan.<subnet>.<vcn>.oraclevcn.com` | DB System → *Network* section | Everything that connects to Oracle |
| CDB service name | `<db_unique_name>.<subnet>.<vcn>.oraclevcn.com` | DB System → Databases → your DB → **DB connection** | SYSDBA scripts, Oracle exporter |
| PDB service name | `XSTRPDB.<subnet>.<vcn>.oraclevcn.com` | Same page, or `lsnrctl services` | `ordermgmt` scripts, `tnsnames.ora` |
| CDB name (`DB_NAME`) | `cdcdb` | What you typed in phase 2 | `database.dbname` in the connector config |
| SYS password | — | What you typed in phase 2 | SYSDBA scripts |
| `ordermgmt`, `c##xstrmadmin`, `c##cfltuser` passwords | — | You choose them in phase 4 (scripts prompt) | Load scripts, `06`, connector config |
| XStream service name | `SYS$C##XSTRMADMIN.Q$_XOUT_<n>.0.<DB_NAME>.<domain>` | Query in phase 4 | `database.service.name` |
| VM IP | — | Phase 3 (public IP, or private IP via Bastion) | SSH |

---

## Phase 1: Network

You need one VCN with a **private subnet for the database** and a **public subnet for the VM**. A private VM behind OCI Bastion also works (and is what the reference deployment used); see the [private subnet option](#option-everything-in-one-private-subnet-tested-reference-layout) below.

1. OCI Console → **Networking → Virtual cloud networks → Start VCN Wizard → Create VCN with Internet Connectivity**.
   - Name: `cdc-lab-vcn`, CIDR `10.0.0.0/16`. Accept the default public and private subnets.
2. Open the **private subnet's security list** and add an ingress rule:
   - Source `10.0.0.0/16` (the VCN), TCP, destination port **1521** (Oracle SQL*Net, used by the connector, SQL*Plus and the Oracle exporter).
3. Open the **public subnet's security list** and make sure SSH (TCP 22) is allowed **from your own IP** (`<your-ip>/32`), not `0.0.0.0/0`.
4. Do **not** open Kafka (9092–9095), Connect (8083), Grafana (3000) or Prometheus (9090). You'll reach them through an SSH tunnel; see [ARCHITECTURE.md › Network Components](ARCHITECTURE.md#network-components).

✅ **Checkpoint:** VCN with two subnets; 1521 open from the VCN to the private subnet; 22 open from your IP to the public subnet.

### Option: everything in one private subnet (tested reference layout)

The reference deployment ([REFERENCE-DEPLOYMENT.md](REFERENCE-DEPLOYMENT.md)) put the RAC **and** the connector VM in the same private subnet, with no public IPs. That's more secure and works well, but needs three extra pieces:

| Need | Why | How (OCI CLI; Console equivalents work too) |
|------|-----|------------------------------------------------|
| **NAT gateway + route** | The VM must reach GitHub, Docker Hub, Confluent Hub and Maven for the build. A service gateway alone only covers `dnf`. | `oci network nat-gateway create --vcn-id <vcn> --display-name lab-nat-gw`, then add `0.0.0.0/0 → lab-nat-gw` to the subnet's route table (keep existing rules) |
| **Bastion** | SSH from your workstation to a private VM | `oci bastion bastion create --bastion-type STANDARD --target-subnet-id <subnet> --client-cidr-list '["<your-ip>/32"]' --name lab-bastion --max-session-ttl 10800` |
| **Port-forwarding session** | No Bastion agent plugin needed on the VM | `oci bastion session create-port-forwarding --bastion-id <bastion> --target-private-ip <vm-ip> --target-port 22 --session-ttl 10800 --ssh-public-key-file <key.pub>`; then `ssh -i <key> -N -L 2222:<vm-ip>:22 -p 22 <session-ocid>@host.bastion.<region>.oci.oraclecloud.com` and `ssh -i <key> -p 2222 opc@localhost` |

Notes from the reference run:
- The subnet's default "all TCP from the VCN" rule already covered 22 (bastion → VM) and 1521 (VM → SCAN).
- A new bastion session can answer `Permission denied (publickey)` for up to a minute after it shows ACTIVE. Retry.
- Sessions last at most 3 hours; create a new one when it expires. For quick checks, **Cloud Shell → Network: private network** into the subnet also works.
- Reach Grafana with an extra forward through the same tunnel, e.g. `ssh -i <key> -p 2222 -N -L 3000:localhost:3000 opc@localhost`.

---

## Phase 2: Oracle RAC DB System

1. OCI Console → **Oracle Database → Oracle Base Database Service → DB systems → Create DB system**.
2. **DB system information**
   - Name: `cdc-lab-rac`, your compartment and availability domain
   - Shape: **VM.Standard.E5.Flex** (or E4.Flex). Reference lab: 8 cores in total.
   - **Total node count: 2**. This is what makes it RAC.
   - Database edition: **Enterprise Edition Extreme Performance** (required for RAC)
   - Storage management: **Oracle Grid Infrastructure** (ASM; required for RAC). 256 GB available storage is plenty.
   - Add your **SSH public key**
   - License type: *License included* or *BYOL*
3. **Network information**
   - VCN `cdc-lab-vcn`, client subnet: the **private** subnet
   - **Hostname prefix: `racdb`**, so the SCAN becomes `racdb-scan.<subnet>.<vcn>.oraclevcn.com` and matches the examples in this repo
4. **Database information**
   - Database name: e.g. `cdcdb` (record it as the CDB name)
   - Version: **19c**
   - **PDB name: `XSTRPDB`.** ⚠️ Every SQL script in this repo uses this PDB name. If you choose another name, replace `XSTRPDB` in `oracle-database/*` and the connector config.
   - Administrator (SYS) password: record it
   - Automatic backups: optional (you can turn them off for a lab)
5. Click **Create DB system** and wait until the state is **Available** (typically 2–3 hours; about 2.5 h in the reference run). **Do phase 3 while you wait.** The SCAN listener starts answering on 1521 before the database exists, so wait for *Available*, not for the port.
6. When it's available, record the **SCAN hostname** (DB system details) and the **CDB and PDB connection strings** (Databases → your database → **DB connection**).

> **Using an existing RAC instead?** Any Oracle 19c or 21c RAC with ASM works if the VM can reach its SCAN on 1521. Either create a PDB named `XSTRPDB` or replace the name in the scripts, and check the tablespace scripts (`01`, `04`), which assume the ASM disk group `+DATA`.

✅ **Checkpoint:** DB System *Available*, **Nodes** tab shows 2 nodes, SCAN and service names recorded.

---

## Phase 3: Connector VM

### 3.1 Create the VM

OCI Console → **Compute → Instances → Create instance**:

- Image: **Oracle Linux 9**
- Shape: **4 OCPUs, 32 GB** (reference: VM.Optimized3.Flex; VM.Standard.E4/E5.Flex work too). 16 GB is enough only without monitoring and downstream.
- Network: `cdc-lab-vcn`, **public** subnet, assign a public IPv4 address
- Boot volume: **100 GB** or more (Kafka data lives on it). Oracle Linux images don't grow into a larger boot volume by themselves; run `sudo /usr/libexec/oci-growfs -y` once after login (the reference VM went from 30 GB to 483 GB usable).
- Add your SSH public key

### 3.2 Base tools, project and Docker

```bash
ssh -i <your-key>.pem opc@<vm-public-ip>

sudo dnf install -y git jq unzip libaio libnsl nmap-ncat   # libnsl: SQL*Plus needs libnsl.so.1, not installed on OL9 by default

git clone --depth 1 https://github.com/ManiselvanSE/Confluent-Oracle-Xstream-CDC-Source-Connector.git
cp -r Confluent-Oracle-Xstream-CDC-Source-Connector/oracle-RAC-kafka-pipeline-setup-on-OCI ~/
cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI

sudo ./docker/scripts/install-docker.sh
exit                                   # log out so the docker group applies
```

Log back in and check:

```bash
ssh -i <your-key>.pem opc@<vm-public-ip>
docker run --rm hello-world && docker compose version
```

### 3.3 Oracle Instant Client (Basic + SQL*Plus)

1. From the [Instant Client for Linux x86-64 downloads page](https://www.oracle.com/database/technologies/instant-client/linux-x86-64-downloads.html), get the **19.x Basic** and **SQL*Plus** zip files. Copy each link and download it on the VM with `curl -LO <url>`, or download on your workstation and `scp` them over.
2. Unzip both into `/opt/oracle/instantclient`:

   ```bash
   sudo mkdir -p /opt/oracle/instantclient
   sudo unzip -o instantclient-basic-linux.x64-19.*.zip   -d /opt/oracle/instantclient
   sudo unzip -o instantclient-sqlplus-linux.x64-19.*.zip -d /opt/oracle/instantclient
   ls -d /opt/oracle/instantclient/instantclient_19_*      # note the exact directory name
   ```

3. Make it usable from your shell (use your directory name):

   ```bash
   IC=/opt/oracle/instantclient/instantclient_19_30
   echo "export LD_LIBRARY_PATH=$IC:\$LD_LIBRARY_PATH; export PATH=$IC:\$PATH" >> ~/.bashrc && source ~/.bashrc
   ls $IC/ojdbc8.jar $IC/xstreams.jar && sqlplus -v     # both jars must exist; the connector needs them
   ```

### 3.4 Test connectivity to RAC (once phase 2 is done)

```bash
export SCAN=racdb-scan.<subnet>.<vcn>.oraclevcn.com
export CDB_SVC=<cdb-service-name>
export PDB_SVC=XSTRPDB.<subnet>.<vcn>.oraclevcn.com

nc -zv $SCAN 1521
printf 'select instance_name, host_name from gv$instance;\nexit\n' > /tmp/instances.sql
sqlplus -L "sys@//$SCAN:1521/$CDB_SVC as sysdba" @/tmp/instances.sql
```

SQL*Plus prompts for the password, which keeps it out of your shell history. Keep the SQL in a file (`@file`) as shown: if you pipe SQL into `sqlplus` instead, the first piped line is taken as the password and the login fails.

✅ **Checkpoint:** Docker works, both jars are present, and the query lists **two** instances.

---

## Phase 4: Configure Oracle for XStream

Run the scripts **from the VM** in this order. Keep the `SCAN`, `CDB_SVC` and `PDB_SVC` variables from 3.4.

```bash
cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI/oracle-database
SYS="sys@//$SCAN:1521/$CDB_SVC as sysdba"
```

| # | Command | Connects as | What it does |
|---|---------|-------------|--------------|
| 01 | `sqlplus -L "$SYS" @01-create-sample-schema.sql` | SYS | Creates the `ORDERMGMT` schema in `XSTRPDB`. **Prompts** for a new `ordermgmt` password |
| 02 | `sqlplus -L "$SYS" @02-enable-xstream.sql` | SYS | Sets `enable_goldengate_replication=TRUE`; shows ARCHIVELOG mode (OCI DB Systems normally have it on) |
| 03 | `sqlplus -L "$SYS" @03-supplemental-logging.sql` | SYS | Database and table supplemental logging |
| 04 | `sqlplus -L "$SYS" @04-create-xstream-users.sql` | SYS | Creates `c##xstrmadmin` (XStream admin) and `c##cfltuser` (connector). **Prompts** for both passwords |
| 04b | `sqlplus -L "$SYS" @04b-grant-ordermgmt-select.sql` | SYS | **Required:** lets the connector read every `ORDERMGMT` table |
| 05 | `sqlplus -L "ordermgmt@//$SCAN:1521/$PDB_SVC" @05-load-sample-data.sql` | ordermgmt | Sample rows |
| 12 | `sqlplus -L "$SYS" @12-create-mtx-transaction-items.sql` | SYS | Creates `MTX_TRANSACTION_ITEMS` (used by the demo, failover lab and downstream example). Run it **before 06** so the outbound server includes it |
| 06 | `sqlplus -L "c##xstrmadmin@//$SCAN:1521/$CDB_SVC" @06-create-outbound-ordermgmt.sql` | c##xstrmadmin (**not** AS SYSDBA) | Creates capture `CONFLUENT_XOUT1` and outbound server `XOUT`, sets the connect user and the RAC service option |
| 08 | `sqlplus -L "$SYS" @08-verify-xstream-outbound.sql` | SYS | Verifies the configuration |

> Passwords must satisfy the OCI DB System password policy: 2+ uppercase, 2+ lowercase, 2+ digits and **2+ special characters from `_`, `#`, `-`** (otherwise `ORA-28003` / `ORA-20000`). If a password contains `@`, enter it at the prompt rather than in a connect string.

Now get the **XStream service name** for the connector:

```bash
printf "select distinct network_name from gv\$services where name like '%%XOUT%%';\nexit\n" > /tmp/xstream_service.sql
sqlplus -s -L "$SYS" @/tmp/xstream_service.sql
```

With `06` run as `c##xstrmadmin` (as above) it looks like `SYS$C##XSTRMADMIN.Q$_XOUT_<n>.0.<DB_NAME>.<domain>` (it would be `SYS$SYS.Q$_XOUT_…` if `06` ran as SYS). The number changes whenever the outbound server is recreated, so always use what the query returns.

> **Automating these scripts?** `01`, `04` and `19` prompt with `ACCEPT`, which SQL*Plus doesn't read from piped input. Either run them interactively, or replace each `ACCEPT <var> …` line with `DEFINE <var> = "<value>"` before feeding the script to SQL*Plus (the reference run used a small wrapper that did this and masked secrets in the output).

✅ **Checkpoint:** `08` shows outbound `XOUT` with connect user `C##CFLTUSER`, capture `CONFLUENT_XOUT1` is ENABLED, and you have the `SYS$C##XSTRMADMIN.Q$_XOUT_...` service name. Optionally run [`17-rac-xstream-placement.sql`](../oracle-database/17-rac-xstream-placement.sql) to see which instance runs XStream.

---

## Phase 5: Start the pipeline

```bash
cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI

# 1. Docker settings: Instant Client path (and Grafana/PostgreSQL passwords if you use those)
cp docker/.env.example docker/.env
vi docker/.env            # ORACLE_INSTANTCLIENT_PATH=/opt/oracle/instantclient/instantclient_19_30

# 2. Connector config (the copy is git-ignored; never commit it)
cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json
vi xstream-connector/oracle-xstream-rac-docker.json
```

Set these fields:

| Field | Value |
|-------|-------|
| `database.hostname` | Your SCAN hostname |
| `database.password` | The `c##cfltuser` password |
| `database.dbname` | Your CDB name (e.g. `cdcdb`) |
| `database.service.name` | The XStream service name from phase 4, with each `$` written as `\\$` (as in the template) |
| `database.pdb.name` | `XSTRPDB` |
| `database.out.server.name` | `xout` (leave as is) |

Then start everything:

```bash
./docker/scripts/start-docker-cluster-with-monitoring.sh   # what the reference run used; start-docker-cluster.sh skips Prometheus/Grafana
./docker/scripts/precreate-topics.sh
./docker/scripts/deploy-connector.sh

curl -s http://localhost:8083/connectors/oracle-xstream-rac-connector/status | jq '.connector.state, .tasks[].state'
```

The connector takes an initial snapshot of the existing rows, then streams changes.

✅ **Checkpoint:** both states are `"RUNNING"`, and CDC topics exist:

```bash
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --list | grep '^racdb\.'
```

> If you see only some topics (for example only `REGIONS`), `04b` didn't run. If you see topics named `racdb.XSTRPDB.ORDERMGMT.*`, use that prefix in the commands below.

---

## Phase 6: Verify end to end

In one terminal, watch the topic:

```bash
docker exec kafka1 kafka-console-consumer --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --topic racdb.ORDERMGMT.MTX_TRANSACTION_ITEMS
```

In another terminal, insert a row as `ordermgmt`:

```bash
cat > /tmp/hello.sql <<'SQL'
INSERT INTO ordermgmt.mtx_transaction_items (
  transfer_id, party_id, user_type, entry_type, account_id, transfer_date, transaction_type,
  second_party, provider_id, txn_sequence_number, payment_type_id, second_party_provider_id,
  unique_seq_number, transfer_status, user_name)
VALUES ('TRF-HELLO', 'P001', 'REG', 'DR', 'ACC001', SYSDATE, 'TRANS',
        'P002', 1, 1, 1, 1, 'HELLO-CDC-1', 'COM', 'GettingStarted');
COMMIT;
exit
SQL
sqlplus -L "ordermgmt@//$SCAN:1521/$PDB_SVC" @/tmp/hello.sql
```

Within a few seconds the consumer prints an event with `"op":"c"` and your row under `"after"`. Try an `UPDATE` (`"op":"u"`, with `before` and `after`) and a `DELETE` (`"op":"d"`).

🎉 **The pipeline is working.**

---

## Phase 7: Explore

| Explore | Start here | What you'll see |
|---------|------------|-----------------|
| **Guided live demo** | [Phase 6](#phase-6-verify-end-to-end) and the README's [demo section](../README.md#demo-end-to-end-flow) | Insert/update/delete in Oracle and watch the events arrive |
| **Operational monitoring** | Already running if you started with `start-docker-cluster-with-monitoring.sh`. Open Grafana through a tunnel: `ssh -i <key>.pem -L 3000:localhost:3000 opc@<vm-ip>` (private VM: add `-L 3000:localhost:3000` to the Bastion tunnel) → http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `docker/.env`) | *Kafka Overview* and *Oracle XStream CDC - Operations* dashboards: health, per-hop throughput, latency, alerts. Guide: [OPERATIONAL-MONITORING.md](../monitoring/docs/OPERATIONAL-MONITORING.md) |
| **Oracle-side metrics and failover detection** | Create the monitoring user ([`19-create-monitoring-user.sql`](../oracle-database/19-create-monitoring-user.sql)), set `ORACLE_MONITOR_*` in `docker/.env`, run `./docker/scripts/start-oracle-exporter.sh` | Which instance runs XStream, capture and outbound state, capture latency |
| **RAC failover** | [RAC-FAILOVER-LAB.md](RAC-FAILOVER-LAB.md) | Abort or relocate the XStream instance under load, then check Kafka for gaps (expect zero) |
| **Downstream to PostgreSQL** | [downstream/README.md](../downstream/README.md): Option A `./docker/scripts/start-downstream.sh` (Python consumer); Option B switch to Avro mode, then `./docker/scripts/deploy-jdbc-sink.sh` | A PostgreSQL copy kept in sync, either as typed tables (JDBC sink connector) or as current state + change history (Python consumer) |
| **Throughput** | `ORDMGMT_PWD='<pwd>' ./oracle-database/run-generate-heavy-cdc-load.sh 100000` (needs `tnsnames.ora`, see [oracle-database/README.md](../oracle-database/README.md)) → [reference results](REFERENCE-DEPLOYMENT.md#throughput), [PERFORMANCE-OPTIMIZATION.md](PERFORMANCE-OPTIMIZATION.md) | How fast changes flow and where the bottleneck is |
| **Add your own table** | [`11-add-table-to-cdc.sql`](../oracle-database/11-add-table-to-cdc.sql) (then add the table to `table.include.list` and restart the connector) | Extending CDC to new tables |

---

## Phase 8: Day-2 basics

| Task | Command |
|------|---------|
| Connector status | `curl -s localhost:8083/connectors/oracle-xstream-rac-connector/status \| jq` |
| Restart failed tasks | `curl -s -X POST "localhost:8083/connectors/oracle-xstream-rac-connector/restart?includeTasks=true&onlyFailed=true"` |
| Connect logs | `docker logs --since 10m connect` |
| Stop / start the stack (data kept) | `./docker/scripts/stop-docker-cluster.sh` / `./docker/scripts/start-docker-cluster-with-monitoring.sh` |
| XStream status in Oracle | `sqlplus -L "$SYS" @oracle-database/09-check-and-start-xstream.sql` |
| Where XStream runs (RAC) | `sqlplus -L "$SYS" @oracle-database/17-rac-xstream-placement.sql` |

---

## Phase 9: Tear down

1. **Remove the connector and containers** on the VM (`-v` deletes Kafka and PostgreSQL data):

   ```bash
   cd ~/oracle-RAC-kafka-pipeline-setup-on-OCI
   for c in postgres-jdbc-sink oracle-xstream-rac-connector-avro oracle-xstream-rac-connector; do
     curl -s -X DELETE localhost:8083/connectors/$c; done
   docker compose -f docker/docker-compose.yml -f docker/docker-compose.monitoring.yml \
     -f docker/docker-compose.downstream.yml -f docker/docker-compose.oracle-exporter.yml down -v --remove-orphans
   ```

2. **Drop XStream in Oracle** (only if you keep the database; skip if you terminate it):

   ```bash
   sqlplus -L "c##xstrmadmin@//$SCAN:1521/$CDB_SVC" @oracle-database/10-teardown-xstream-outbound.sql
   ```

3. **Terminate the cloud resources** in the OCI Console, in this order:
   1. Compute → Instances → your VM → **Terminate** (also delete the boot volume)
   2. Oracle Base Database Service → DB systems → `cdc-lab-rac` → **Terminate**
   3. Networking → `cdc-lab-vcn` → **Delete** (after the VM and DB System are gone)

> Stopping the DB System nodes reduces cost, but storage is still billed. Terminate it to stop all charges.

✅ **Checkpoint:** no instances, DB systems or VCN left in the compartment.

---

## If something goes wrong

| Symptom | Likely cause | Fix |
|---------|--------------|-----|
| `nc` to SCAN:1521 times out | Security list rule missing, or the VM is in another VCN | Phase 1, step 2 |
| `ORA-12514` (service not known) | Wrong service name, or the XStream service is moving after a failover | Re-run the `gv$services` query; update `database.service.name` |
| `ORA-01017` / `ORA-01031` for `c##xstrmadmin` | Connected `AS SYSDBA` | Connect as `c##xstrmadmin` without `AS SYSDBA` |
| `ORA-28000` (account locked) | Too many failed logins | `oracle-database/unlock-ordermgmt.sh`, or `ALTER USER ... ACCOUNT UNLOCK` |
| `No suitable driver` / OCI driver errors | `ORACLE_INSTANTCLIENT_PATH` wrong, or jars missing | Phase 3.3; check `docker/.env` and restart Connect |
| Only some topics appear | `04b` not run | Run `04b`, then make a change in the missing tables |
| `permission denied` on a script | Folder copied without executable bits | `chmod +x docker/scripts/*.sh oracle-database/*.sh` |
| `docker: permission denied` | Still in the old login session | Log out and back in after `install-docker.sh` |
| `SP2-0306: Invalid option` right after `Enter password:` | SQL was piped into `sqlplus`, so the first line became the password | Put the SQL in a file and run `sqlplus … @file` (as in this guide) |
| `libnsl.so.1: cannot open shared object file` | SQL*Plus on OL9 | `sudo dnf install -y libnsl` |
| `ORA-20000` / `ORA-28003` creating users | OCI password policy | 2+ uppercase, 2+ lowercase, 2+ digits, 2+ special (`_ # -`) |

More: [troubleshooting/TROUBLESHOOTING.md](../troubleshooting/TROUBLESHOOTING.md).
