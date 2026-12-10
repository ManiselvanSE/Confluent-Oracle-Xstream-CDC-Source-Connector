# Oracle XE 21c → XStream CDC → Confluent Platform 8.x → Oracle (Terraform lab)

Terraform turns **one existing EC2 host** into a complete change-data-capture lab, all in Docker:

- **Oracle Database 21c XE** with XStream enabled and the `ORDERMGMT` sample schema
- **Confluent Platform 8.3** (KRaft broker, Schema Registry, Kafka Connect, Control Center)
- **Oracle XStream CDC Source connector** `XSTREAMCDC0`: Oracle `ORDERMGMT` → Kafka topics (Avro)
- **JDBC Sink connector** `JDBCSINK0`: Kafka topics → Oracle `ORDERMGMT_SINK` (inserts, updates, deletes)

## How the lab works

### The data pipeline

A change made in Oracle shows up as an event in Kafka within seconds, and the JDBC sink applies the
same change to a second schema. You can watch every hop.

```mermaid
flowchart LR
    subgraph ORA["Oracle XE 21c · PDB XEPDB1"]
        SRC[("ORDERMGMT<br/>source tables<br/>ORDERS, ORDER_ITEMS, CUSTOMERS")]
        REDO["Redo / archive logs"]
        CAP["XStream capture<br/>CONFLUENT_XOUT1"]
        XOUT["XStream outbound server<br/>XOUT"]
        SINKDB[("ORDERMGMT_SINK<br/>target tables")]
    end

    subgraph CP["Confluent Platform 8.3"]
        subgraph CONNECT["Kafka Connect"]
            XS["XStream CDC Source<br/>XSTREAMCDC0"]
            JDBC["JDBC Sink<br/>JDBCSINK0"]
        end
        TOPICS[["Kafka topics<br/>XEPDB1.ORDERMGMT.#lt;TABLE#gt;"]]
        SR["Schema Registry<br/>Avro schemas"]
    end

    APP(["You: INSERT / UPDATE / DELETE"]) --> SRC
    SRC -- "1 commit writes redo" --> REDO
    REDO -- "2 capture reads changes" --> CAP
    CAP --> XOUT
    XOUT -- "3 streams LCRs as C##CFLTUSER" --> XS
    XS -- "4 change events, Avro" --> TOPICS
    XS -. "registers schemas" .-> SR
    TOPICS -- "5 consumes events" --> JDBC
    JDBC -. "reads schemas" .-> SR
    JDBC -- "6 upsert / delete by primary key" --> SINKDB
```

1. You change rows in `ORDERMGMT` and commit. Oracle writes the change to its redo log.
2. The XStream **capture** process reads the redo for the captured tables (no triggers, no polling).
3. The **outbound server** `XOUT` hands the changes to the connector, which logs in as `C##CFLTUSER`.
4. `XSTREAMCDC0` writes one event per row change to topic `XEPDB1.ORDERMGMT.<TABLE>`, as Avro with
   `before`/`after` images, and registers the schema in Schema Registry.
5. `JDBCSINK0` reads those topics.
6. It applies each insert, update and delete to `ORDERMGMT_SINK`, keyed on the primary key, so the
   two schemas stay in sync.

### What runs where

Everything runs in Docker on one EC2 host. Ports listen on `127.0.0.1` only, so you reach them
through an SSH tunnel from your laptop.

```mermaid
flowchart LR
    subgraph LAPTOP["Your laptop"]
        TF["Terraform"]
        BROWSER["Browser<br/>localhost:9021"]
        SQLDEV["SQL Developer / DBeaver<br/>localhost:1521 (optional)"]
    end

    subgraph EC2["EC2 host · Amazon Linux 2023 · t3.xlarge"]
        subgraph DOCKER["Docker Compose · ~/cdc-xstream"]
            ORACLE[("oracle21c<br/>:1521")]
            BROKER["broker<br/>Kafka KRaft :9092"]
            SRC["schema-registry<br/>:8081"]
            CONN["connect<br/>:8083<br/>XStream CDC + JDBC"]
            C3["control-center :9021<br/>+ prometheus + alertmanager"]
        end
    end

    TF -- "SSH :22<br/>uploads scripts, runs stages" --> EC2
    BROWSER -- "SSH tunnel" --> C3
    SQLDEV -- "SSH tunnel" --> ORACLE
    ORACLE <-->|"XStream / JDBC"| CONN
    CONN <--> BROKER
    CONN <--> SRC
    C3 --> BROKER
    C3 --> CONN
    C3 --> SRC
```

### What `terraform apply` does

Terraform creates no AWS resources. It runs seven stages on your existing host over SSH, in order.
Each stage re-runs only when its inputs change.

```mermaid
flowchart TD
    A["terraform apply"] --> B["1 teardown<br/>registers docker compose down for destroy"]
    B --> C["2 bootstrap<br/>upload files, preflight checks, install Docker"]
    C --> D["3 oracle<br/>start XE 21c, ARCHIVELOG, supplemental logging,<br/>XStream users, ORDERMGMT schema, outbound server XOUT"]
    D --> E["4 confluent<br/>build Connect image, start broker,<br/>Schema Registry, Connect, Control Center"]
    E --> F["5 connector<br/>create XSTREAMCDC0"]
    F --> G["6 jdbc_sink<br/>create ORDERMGMT_SINK and JDBCSINK0"]
    G --> H["7 validation<br/>validate.sh: all checks + end-to-end test"]
    H --> I(["Lab ready: PASS"])
```

### Components

| Container | Purpose | Port (on host `127.0.0.1`) |
|-----------|---------|------|
| `oracle21c` | Oracle XE 21c (CDB `XE`, PDB `XEPDB1`) | 1521 |
| `broker` | Kafka (cp-server, KRaft) | 9092 (inside Docker: `broker:29092`) |
| `schema-registry` | Schema Registry | 8081 |
| `connect` | Kafka Connect with the XStream CDC and JDBC connectors | 8083 |
| `control-center`, `prometheus`, `alertmanager` | Control Center UI | 9021 |

---

## Before you start (workshop attendees)

- **You need your own AWS account.** Each attendee runs their own lab on their own EC2 host.
- **It costs money while it runs.** A `t3.xlarge` with a 100 GB volume is billed by the hour.
  Stop or terminate the instance when you're done (see [Tear down](#tear-down)).
- **Allow about 45–60 minutes.** The first `terraform apply` takes ~30–45 min (mostly Oracle setup).
- **Default password.** All Oracle users created by the lab (SYS/SYSTEM, `C##GGADMIN`, `C##CFLTUSER`,
  `ORDERMGMT_SINK`) use `Confluent12!` unless you override them in `terraform.tfvars`.
- **Keep the ports private.** By default every lab port listens on `127.0.0.1` only and you reach it
  through an SSH tunnel. Only open port 22, and only to your own IP.
- **This is a lab, not production.** Plaintext Kafka, no auth, single broker.

---

## Part 1: Deploy

### Prerequisites

- An **x86_64 Amazon Linux 2023** EC2 host, **≥ 16 GB RAM** (`t3.xlarge`), **100 GB root volume**
- Security group: TCP 22 from the machine running Terraform. The host needs outbound HTTPS.
- Git and Terraform ≥ 1.5 on the machine that runs Terraform (your laptop or the EC2 host itself).
  On Amazon Linux 2023:

```bash
sudo dnf install -y git dnf-plugins-core
sudo dnf config-manager --add-repo https://rpm.releases.hashicorp.com/AmazonLinux/hashicorp.repo
sudo dnf install -y terraform
```

### Step 1: Get the code and configure

```bash
git clone https://github.com/ManiselvanSE/Confluent-Oracle-Xstream-CDC-Source-Connector.git
cd Confluent-Oracle-Xstream-CDC-Source-Connector/CP-Oracle-Xstream-Lab-Setup
cp terraform.tfvars.example terraform.tfvars
vi terraform.tfvars      # set host and ssh_private_key_path (passwords default to Confluent12!)
```

> Terraform connects to `host` over SSH, even when it runs on the EC2 host itself.
> `ssh_private_key_path` must point to the `.pem` key **on the machine running Terraform**,
> and the security group must allow port 22 from that machine.

#### Running Terraform on the EC2 host? Copy your key there first

If you run Terraform **on your laptop**, set `ssh_private_key_path` to the key's path on your laptop
and skip this part.

If you run Terraform **on the EC2 host itself**, the `.pem` key must also be on the host:

1. **On your laptop**, copy the key to the host:
   ```bash
   scp -i /path/to/<your-key>.pem /path/to/<your-key>.pem ec2-user@<EC2_PUBLIC_IP>:~/
   ```
2. **On the EC2 host**, lock down the key and point `terraform.tfvars` at it:
   ```bash
   chmod 400 ~/<your-key>.pem
   sed -i 's|^ssh_private_key_path.*|ssh_private_key_path = "/home/ec2-user/<your-key>.pem"|' terraform.tfvars
   grep -E '^(host|ssh_private_key_path)' terraform.tfvars
   ```
3. Check that `host` is the instance's **current** public IP (it changes after a stop/start).
   When Terraform runs on the host itself, `host = "127.0.0.1"` also works.

If the key is missing, `terraform plan` stops with `ssh_private_key_path: no key file at this path`.

### Step 2: Plan and apply

```bash
terraform init
terraform plan
terraform apply          # ~30–45 min on the first run
```

`terraform plan` shows **7 resources to add**. These are `terraform_data` stages: each one runs
scripts on the host over SSH. No AWS resources are created.

| # | Resource | What it does on the host |
|---|----------|--------------------------|
| 1 | `terraform_data.teardown` | Nothing on create. On `terraform destroy` it runs `docker compose down` |
| 2 | `terraform_data.bootstrap` | Uploads the files to `~/cdc-xstream`, checks disk/RAM/OS, installs Docker |
| 3 | `terraform_data.oracle` | Starts Oracle XE 21c, enables XStream, loads `ORDERMGMT`, creates the outbound server `XOUT` |
| 4 | `terraform_data.confluent` | Builds the Connect image and starts the broker, Schema Registry, Connect and Control Center |
| 5 | `terraform_data.connector` | Creates the XStream CDC source connector `XSTREAMCDC0` |
| 6 | `terraform_data.jdbc_sink` | Creates schema `ORDERMGMT_SINK` and the JDBC sink connector `JDBCSINK0` |
| 7 | `terraform_data.validation[0]` | Runs `validate.sh`: all checks + an end-to-end test |

The plan also lists the **outputs** you'll use later: `ssh`, `ssh_tunnel`, `validate`,
`connector_status`, `kafka_topics`, `oracle_connections`, `control_center_url` and `jdbc_sink`.

The run ends with `validate.sh` printing PASS/FAIL for every check, including an end-to-end
insert/delete through the whole pipeline. If everything passes, the lab is ready.

---

## Part 2: Explore the lab (step by step)

There are two directories. Don't mix them up:

| Directory | What it is | Run here |
|-----------|-----------|----------|
| `CP-Oracle-Xstream-Lab-Setup` (where you cloned the repo) | Terraform code | `terraform ...` |
| `~/cdc-xstream` on the EC2 host | The running lab (created by Terraform) | `bin/demo.sh`, `docker compose` |

Unless stated otherwise, run commands **on the EC2 host** in the lab directory:

```bash
cd ~/cdc-xstream
```

> `bin/demo.sh` is a helper that wraps the longer commands. Each section shows the helper
> and the plain command it runs.

### Step 3: See the Terraform resources and outputs (in the Terraform directory)

```bash
terraform state list          # the terraform_data stages that were applied
terraform output              # every output
terraform output kafka_topics # the CDC topics
```

`terraform output ssh` and `terraform output ssh_tunnel` print the commands to log in and to open
the tunnel.

**SSH tunnel (needed for Control Center).** The lab ports listen on `127.0.0.1` on the host only.
To open Control Center in your browser, run the tunnel **on your laptop**, even if Terraform ran on
the EC2 host. Keep it running in its own terminal:

```bash
ssh -i <path-to-key.pem> -N -L 9021:localhost:9021 -L 8081:localhost:8081 -L 8083:localhost:8083 ec2-user@<host>
```

It prints nothing while it runs. Then open http://localhost:9021 on your laptop.

### Step 4: See what was created on the host

```bash
ls -la ~/cdc-xstream                          # .env, docker-compose.yml, bin/, oracle/, connect/, connector/
sudo docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'   # all containers and their state
sudo docker images | grep -E 'cdc-xstream|confluentinc|oracle'
sudo docker volume ls | grep cdc-xstream      # persistent Oracle and Kafka data
bin/demo.sh status                            # containers + connector states in one view
```

### Step 5: Oracle source and XStream

```bash
bin/demo.sh oracle
```

This shows ARCHIVELOG, supplemental logging, the capture process `CONFLUENT_XOUT1`, the
outbound server `XOUT` and the captured tables with their primary keys.

To query it yourself:

```bash
sudo docker exec -it -e ORACLE_SID=XE oracle21c sqlplus / as sysdba
```
```sql
SELECT log_mode, supplemental_log_data_min, supplemental_log_data_all FROM v$database;
SELECT capture_name, status FROM dba_capture;
SELECT server_name, connect_user, status FROM dba_xstream_outbound;
SELECT server_name, state, total_messages_sent FROM gv$xstream_outbound_server;
ALTER SESSION SET CONTAINER = XEPDB1;
SELECT table_name, num_rows FROM dba_tables WHERE owner = 'ORDERMGMT' ORDER BY 1;
EXIT
```

### Step 6: Confluent Platform components

```bash
# Kafka broker (KRaft)
sudo docker exec broker kafka-metadata-quorum --bootstrap-server broker:29092 describe --status
sudo docker exec broker kafka-broker-api-versions --bootstrap-server broker:29092 | head -1

# Schema Registry
curl -s localhost:8081/config | jq            # global compatibility level
curl -s localhost:8081/subjects | jq          # all subjects

# Kafka Connect
curl -s localhost:8083/ | jq                                # worker version
bin/demo.sh plugins                                         # installed plugins (XStream CDC + JDBC)
curl -s "localhost:8083/connectors?expand=status" | jq      # both connectors with status
```

#### Open Control Center (SSH tunnel)

Control Center listens on `127.0.0.1:9021` on the EC2 host only, so reach it through an SSH tunnel.

1. **On the EC2 host**, check that it is up (`200` = OK):
   ```bash
   curl -s -o /dev/null -w '%{http_code}\n' localhost:9021
   ```
2. **On your laptop**, open a new terminal and start the tunnel. Leave it running; it prints nothing:
   ```bash
   ssh -i <path-to-key.pem> -N -L 9021:localhost:9021 ec2-user@<ec2-public-ip>
   # example:
   ssh -i ~/.ssh/my-key.pem -N -L 9021:localhost:9021 ec2-user@203.0.113.10
   ```
3. **On your laptop**, open **http://localhost:9021** in a browser.
4. When you're done, press `Ctrl-C` in the tunnel terminal.

In Control Center, **Topics** shows the CDC topics and their messages, **Connect** shows
`XSTREAMCDC0` and `JDBCSINK0`, and **Schema Registry** shows the subjects. Broker charts fill in
after 2–3 minutes.

![Control Center cluster overview](images/c3-cluster-overview.png)

If port 9021 is already in use on your laptop, use `-L 19021:localhost:9021` and open
http://localhost:19021.

### Step 7: Source connector `XSTREAMCDC0`

```bash
curl -s localhost:8083/connectors/XSTREAMCDC0/status | jq   # connector + task RUNNING
bin/demo.sh config XSTREAMCDC0                              # config, passwords masked
curl -s localhost:8083/connectors/XSTREAMCDC0/topics | jq   # topics it writes to
sudo docker logs --tail 50 connect                          # worker log
```

In Control Center: **Connect → connect-default**. Both connectors should show **Running** with 1 task.

![Control Center connectors](images/c3-connectors.png)

### Step 8: Kafka topics

```bash
# List the CDC topics
sudo docker exec broker kafka-topics --bootstrap-server broker:29092 --list | grep XEPDB1

# Partitions, leader and config of one topic
sudo docker exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic XEPDB1.ORDERMGMT.ORDERS

# Message count per topic and retention
bin/demo.sh topics

# Read the first 3 events (Avro, decoded with Schema Registry)
sudo docker exec schema-registry kafka-avro-console-consumer \
  --bootstrap-server broker:29092 --topic XEPDB1.ORDERMGMT.REGIONS --from-beginning --max-messages 3 \
  --formatter-property schema.registry.url=http://schema-registry:8081 \
  --formatter-property print.key=true

# Last event of a topic, pretty-printed (op, before, after, source.scn)
bin/demo.sh event ORDERS
```

Each event has `op` (`r` = snapshot, `c` = insert, `u` = update, `d` = delete), `before`,
`after` and `source` (SCN, table, transaction). The message key is the table's primary key.

In Control Center: **Topics** lists the 13 `XEPDB1.ORDERMGMT.*` CDC topics.

![Control Center topics](images/c3-topics.png)

### Step 9: Schema Registry subjects

Each topic has a `-key` and a `-value` subject.

```bash
curl -s localhost:8081/subjects | jq
curl -s localhost:8081/subjects/XEPDB1.ORDERMGMT.ORDERS-value/versions | jq
curl -s localhost:8081/subjects/XEPDB1.ORDERMGMT.ORDERS-value/versions/latest | jq -r .schema | jq
curl -s localhost:8081/subjects/XEPDB1.ORDERMGMT.ORDERS-key/versions/latest   | jq -r .schema | jq

bin/demo.sh schema ORDERS     # summary: versions, key fields, value columns
```

In Control Center: **Topics → XEPDB1.ORDERMGMT.ORDERS → Schema** (switch between **Value** and **Key**).

![Control Center topic schema](images/c3-topic-schema.png)

### Step 10: Sink connector `JDBCSINK0` and the sink tables

```bash
curl -s localhost:8083/connectors/JDBCSINK0/status | jq   # connector + task RUNNING
bin/demo.sh config JDBCSINK0                              # config, passwords masked

# Consumer lag of the sink (0 = fully caught up)
sudo docker exec broker kafka-consumer-groups --bootstrap-server broker:29092 --describe --group connect-JDBCSINK0

bin/demo.sh counts            # row counts ORDERMGMT vs ORDERMGMT_SINK, every table should be OK
bin/demo.sh sinkddl ORDERS    # the table DDL the sink generated (auto.create)
```

The sink creates one table per topic in `ORDERMGMT_SINK` (`XEPDB1.ORDERMGMT.ORDERS` →
`ORDERMGMT_SINK.ORDERS`). Oracle `DATE` columns arrive as epoch milliseconds and are stored as `NUMBER(19)`.

#### How change events become rows: the SMTs

SMTs (Single Message Transforms) are configured **only on the JDBC sink**. The source connector
`XSTREAMCDC0` has none, so each message in `XEPDB1.ORDERMGMT.<TABLE>` is the full change event:
`before`, `after`, `op` (`c`/`u`/`d`/`r`) and `source` (SCN, table, timestamp). Any other consumer
still gets the complete change history; the sink reshapes the data for itself.

The sink applies two SMTs, in order (`transforms = "unwrap,route"` in `main.tf`):

| # | SMT | Class | What it does |
|---|-----|-------|--------------|
| 1 | `unwrap` | `io.debezium.transforms.ExtractNewRecordState` | Flattens the change event to the `after` row (`ORDER_ID`, `CUSTOMER_ID`, `STATUS`, …) so it can be written as a table row |
| 2 | `route` | `org.apache.kafka.connect.transforms.RegexRouter` | Renames the topic `XEPDB1.ORDERMGMT.ORDERS` → `ORDERS`. With `table.name.format = ORDERMGMT_SINK.${topic}` the row lands in `ORDERMGMT_SINK.ORDERS` |

**Deletes:** `delete.tombstone.handling.mode = tombstone` makes `unwrap` drop the delete event and
keep the tombstone that follows it (same key, `null` value). With `delete.enabled = true` and
`pk.mode = record_key`, the sink turns the tombstone into `DELETE ... WHERE <primary key>`.

Sink settings that work together with the SMTs:

| Setting | Value | Effect |
|---------|-------|--------|
| `insert.mode` | `upsert` | Inserts and updates become an Oracle `MERGE` on the primary key, so replaying a change is safe |
| `pk.mode` | `record_key` | The primary key comes from the Kafka message key |
| `delete.enabled` | `true` | Tombstones become `DELETE` statements |
| `auto.create` / `auto.evolve` | `true` | Creates the sink tables and adds new columns (used by schema evolution) |

> **Known gap:** no SMT converts Oracle `DATE` values, so `ORDER_DATE` is stored as epoch
> milliseconds in a `NUMBER(19)` column. To get real dates, add a `TimestampConverter` SMT for those
> fields, or pre-create the sink tables with `DATE` columns and set `auto.create = false`.

---

## Part 3: End-to-end INSERT / UPDATE / DELETE

Open **two SSH sessions** on the host, both in `~/cdc-xstream`.

**Terminal 1: watch the change events live** (Ctrl-C to stop)

```bash
bin/demo.sh watch ORDERS ORDER_ITEMS
```

**Terminal 2: change the source and compare with the sink**

```bash
# 1. INSERT: one order with 2 items, in one transaction
bin/demo.sh insert
bin/demo.sh compare ORDERS          # same row in ORDERMGMT and ORDERMGMT_SINK (waits up to 30 s for the sink)
bin/demo.sh compare ORDER_ITEMS

# 2. UPDATE: status -> Shipped, quantity + 1
bin/demo.sh update
bin/demo.sh compare ORDERS

# 3. DELETE: the order (its items go too, via ON DELETE CASCADE)
bin/demo.sh delete
bin/demo.sh compare ORDERS          # gone from both schemas

# 4. Proof
bin/demo.sh counts                  # all tables OK
bin/demo.sh latency                 # time from Oracle COMMIT until the row is in the sink
```

Terminal 1 shows one line per event: `INSERT` with the new row, `UPDATE` with only the
changed columns (`before -> after`), `DELETE` followed by a `TOMBSTONE` (which makes the sink
delete the row).

You can see the same events in Control Center under **Topics → XEPDB1.ORDERMGMT.ORDERS → Messages**.
The newest are at the top: the insert (`before: null`), the update (`before` and `after`), the
delete (`after: null`) and its tombstone (value `null`). Click the eye icon to see a full event.

![Control Center topic messages](images/c3-topic-messages.png)

### The same flow by hand in SQL*Plus

```bash
sudo docker exec -it oracle21c sqlplus ordermgmt/kafka@//localhost:1521/XEPDB1
```
```sql
INSERT INTO regions (region_name) VALUES ('LAB_TEST');
COMMIT;
UPDATE regions SET region_name = 'LAB_TEST_UPDATED' WHERE region_name = 'LAB_TEST';
COMMIT;
DELETE FROM regions WHERE region_name = 'LAB_TEST_UPDATED';
COMMIT;
EXIT
```

After each `COMMIT`, check Kafka and the sink from another terminal:

```bash
bin/demo.sh event REGIONS 2        # the last 2 events on XEPDB1.ORDERMGMT.REGIONS

sudo docker exec -i -e ORACLE_SID=XE oracle21c sqlplus -s / as sysdba <<'EOF'
ALTER SESSION SET CONTAINER = XEPDB1;
SELECT * FROM ordermgmt_sink.regions WHERE region_name LIKE 'LAB_TEST%';
EOF
```

You should see the row appear (insert), change name (update), then disappear (delete).

### Clean up the demo data

```bash
bin/demo.sh reset                  # deletes the orders the demo added, then shows counts
```

Run `bin/demo.sh` with no arguments to list all helper commands (load test, pause sink,
Connect outage, schema evolution).

---

## Part 4: Operate

| Task | How |
|------|-----|
| Re-run all checks | laptop: `terraform output -raw validate \| sh` |
| Change settings / tables / versions | edit `terraform.tfvars` → `terraform apply` |
| Turn Control Center or the JDBC sink on/off | `enable_control_center` / `enable_jdbc_sink` → `terraform apply` |
| Restart everything | host: `cd ~/cdc-xstream && sudo docker compose restart` (data is on volumes) |
| Free archive-log space | host: `sudo bash bin/purge_archivelogs.sh 1` |
| Host IP changed after stop/start | update `host` in `terraform.tfvars` |

### Tear down

```bash
terraform destroy
```

This removes the containers and keeps the Oracle and Kafka volumes. Set
`destroy_purges_data = true` and run `terraform apply` once before destroying to delete the data too.

> `terraform destroy` does **not** stop or delete the EC2 instance (Terraform never created it).
> Stop or terminate it in the AWS console, or you keep paying for it.

### Troubleshooting

| Symptom | Fix |
|---------|-----|
| `PREFLIGHT FAILED: not enough disk` | enlarge the root EBS volume to 100 GB and re-apply (the filesystem grows automatically) |
| Oracle stage takes long | first DB creation takes 10–25 min. Watch `sudo docker logs -f oracle21c` |
| Connector `FAILED` | `curl -s localhost:8083/connectors/XSTREAMCDC0/status \| jq -r '.tasks[0].trace'` and `sudo docker logs connect` |
| Connector RUNNING but no new events | as SYSDBA: `SELECT state FROM v$xstream_capture;` (capture may be waiting for redo) |
| Sink counts show `DIFF` | check lag (Step 10). It drains within seconds unless the sink task failed |
| `ORA-00257` (archiver stuck) | `sudo bash bin/purge_archivelogs.sh 1` |

## Security notes (lab only)

- All lab passwords default to `Confluent12!`, which is public in this repo. Override them in `terraform.tfvars` (git-ignored) if the host is reachable by anyone else. They are also stored in Terraform state and the host's `.env` (mode 600).
- Kafka, Schema Registry and Connect run without TLS or auth and listen on `127.0.0.1` only. Use the SSH tunnel.
- `C##GGADMIN` has `DBA` and the sample user is `ordermgmt/kafka`. Don't reuse this setup beyond a lab.
