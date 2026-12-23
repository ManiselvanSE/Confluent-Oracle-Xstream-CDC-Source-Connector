# Oracle XStream CDC Connector – Node Implementation Runbook

How to install and configure the self-managed **Oracle XStream CDC Source Connector** on a
**Confluent Platform 8** Kafka Connect worker running on **Oracle Enterprise Linux 9**, then deploy a
working connector that streams change data from Oracle into Kafka.

> This runbook covers the self-managed connector on Confluent Platform, not the fully managed
> Confluent Cloud connector.

## Contents

1. [Scope and assumptions](#1-scope-and-assumptions)
2. [Required inputs](#2-required-inputs)
3. [Prerequisites](#3-prerequisites)
4. [Install Kafka Connect on Oracle Enterprise Linux 9](#4-install-kafka-connect-on-oracle-enterprise-linux-9)
5. [Install operating system packages](#5-install-operating-system-packages)
6. [Install Oracle Instant Client](#6-install-oracle-instant-client)
7. [Set the Oracle library path](#7-set-the-oracle-library-path)
8. [Install the connector plugin](#8-install-the-connector-plugin)
9. [Copy the Oracle JARs into the plugin directory](#9-copy-the-oracle-jars-into-the-plugin-directory)
10. [Restart Kafka Connect](#10-restart-kafka-connect)
11. [Verify the connector plugin is available](#11-verify-the-connector-plugin-is-available)
12. [Create the connector configuration](#12-create-the-connector-configuration)
13. [Deploy the connector](#13-deploy-the-connector)
14. [Validate startup](#14-validate-startup)
15. [Functional validation](#15-functional-validation)
16. [Operational notes](#16-operational-notes)
17. [Troubleshooting](#17-troubleshooting)
18. [Completion criteria](#18-completion-criteria)
19. [Handoff notes](#19-handoff-notes)

---

## 1. Scope and assumptions

- The connector requires **Java 17 or higher** (Java 21 is recommended for Confluent Platform 8.3.x).
- The connector runs on Kafka Connect clusters on **Confluent Platform 7.6 or higher**, so Confluent Platform 8 is supported.
- The connector uses the **Oracle XStream Out Java API**. That means it needs the Oracle OCI (thick) JDBC driver and **Oracle Instant Client** on the Connect host.
- The Oracle DBA must finish the database side, including XStream Out configuration, before you start.
- **One connector instance captures from one PDB only.**
- **One XStream outbound server allows only one active client session at a time**, so each connector needs its own outbound server.

## 2. Required inputs

Collect these values before you start:

| Parameter | Example | Notes |
|-----------|---------|-------|
| Connect host | `connect01.example.com` | Oracle Enterprise Linux 9 VM |
| Confluent Platform home | `/opt/confluent` | Base installation directory |
| Connect REST URL | `http://localhost:8083` | Kafka Connect REST endpoint |
| Kafka bootstrap servers | `broker01:9092,broker02:9092` | Used by schema history and internal topics |
| Oracle hostname | `db.example.com` | Oracle listener host |
| Oracle port | `1521` | Oracle listener port |
| Oracle CDB name | `ORCLCDB` | Value for `database.dbname` |
| Oracle service name | `ORCLCDB` | Value for `database.service.name` |
| Oracle PDB name | `ORCLPDB1` | Value for `database.pdb.name` |
| XStream outbound server | `XOUT` | Value for `database.out.server.name` |
| Connector database user | `C##CFLTUSER` | User that attaches to the XStream outbound server |
| Connector database password | `<password>` | Oracle connector user password |
| Topic prefix | `cflt` | Prefix for emitted Kafka topics |
| Table include list | `SAMPLE.EMPLOYEES` | Comma-separated, fully qualified tables |
| Schema history topic | `__orcl-schema-changes.cflt` | Dedicated schema history topic |

## 3. Prerequisites

- Confluent Platform 8 is installed and Kafka Connect runs on an Oracle Enterprise Linux 9 VM.
- Java 17 or higher is installed on the Kafka Connect host (**Java 21 preferred**).
- **The Kafka Connect REST API is reachable** from the implementation host.
- **The Kafka Connect host can reach the Oracle listener** on the required port (usually `1521`).
- **The Kafka Connect host can reach the Kafka brokers** on the broker ports.
- The Oracle DBA has finished the XStream Out setup, including the outbound server and connector user permissions.
- The team has the Confluent entitlement for the Oracle XStream CDC Source Connector.
- The Oracle Instant Client packages are available, along with access to Oracle's software download portal.

### 3.1 Confluent licensing

The Oracle XStream CDC Source Connector is a **Confluent Premium connector** and needs the matching
Confluent entitlement. The Developer license does not cover it.

### 3.2 Oracle database readiness

The Oracle DBA must finish the XStream prerequisites first:

- enable Oracle XStream
- turn on ARCHIVELOG mode
- create the outbound server
- set the connector user as the connect user for the outbound server

### 3.3 Table selection consistency

The XStream rules in the database must match the connector's filter properties
(`table.include.list` / `table.exclude.list`). If they differ, some change events may not be
captured or streamed.

## 4. Install Kafka Connect on Oracle Enterprise Linux 9

Run this section on the OEL 9 VM where the connector will run.

Install helper packages:

```bash
sudo yum install -y curl which
```

Import the Confluent RPM signing key:

```bash
sudo rpm --import https://packages.confluent.io/rpm/8.3/archive.key
```

Create the Confluent repository file:

```bash
sudo tee /etc/yum.repos.d/confluent.repo > /dev/null <<'EOF'
[Confluent]
name=Confluent repository
baseurl=https://packages.confluent.io/rpm/8.3
gpgcheck=1
gpgkey=https://packages.confluent.io/rpm/8.3/archive.key
enabled=1

[Confluent-Clients]
name=Confluent Clients repository
baseurl=https://packages.confluent.io/clients/rpm/centos/$releasever/$basearch
gpgcheck=1
gpgkey=https://packages.confluent.io/clients/rpm/archive.key
enabled=1
EOF
```

Install Confluent Platform:

```bash
sudo yum clean all && sudo yum install -y confluent-platform
```

Install Java before you start Kafka Connect. For Confluent Platform 8.3.x running connectors,
**Java 21 is recommended**. Install it from the OEL 9 repository, then check that `java` is on the
system path:

```bash
java -version
which java
readlink -f "$(which java)"
```

Start Kafka Connect, and optionally enable it at boot:

```bash
sudo systemctl start confluent-kafka-connect
sudo systemctl enable confluent-kafka-connect
```

Check that Kafka Connect is running:

```bash
sudo systemctl status confluent-kafka-connect
curl -s http://localhost:8083/
```

In this single-node deployment, Kafka Connect only needs to be on this VM. Package-based Confluent
Platform installs name the systemd service `confluent-kafka-connect`.

## 5. Install operating system packages

Run this on the Kafka Connect node where the connector will run. Skip broker-only hosts, Schema
Registry hosts and the Oracle database host, unless that host also runs Kafka Connect.

Install the package Oracle Instant Client needs:

```bash
sudo dnf install -y libaio
```

RHEL-family systems often hit an error where the OCI driver can't find `libnsl.so.1`. To prevent it,
install `libnsl` and create the compatibility symlink:

```bash
sudo dnf install -y libnsl
sudo ln -sf /usr/lib64/libnsl.so.2 /usr/lib64/libnsl.so.1
```

## 6. Install Oracle Instant Client

The connector uses the OCI-based XStream Out path, so it needs Oracle Instant Client. **The Instant
Client version must match the JDBC driver version** used by the connector dependencies.

Download from the Oracle software download portal:

1. Open the Oracle Instant Client download page and sign in with an Oracle account (create one if needed).
2. Pick the Instant Client version that matches the JDBC driver version you plan to use.
3. Choose the **Linux x86-64** package for Oracle Enterprise Linux 9.
4. Download the **Instant Client Basic Package** ZIP.
5. Download the **Instant Client JDBC Supplement Package** ZIP. It contains `ojdbc8.jar` and `xstreams.jar`, which the connector needs.
6. For internationalization support, also download the package that provides `orai18n.jar`.
7. Accept the Oracle license terms if prompted.
8. If you downloaded on another workstation, copy the ZIPs to the Kafka Connect host.

Extract to `/opt/oracle`:

```bash
sudo mkdir -p /opt/oracle
sudo unzip instantclient-*.zip -d /opt/oracle
ls -1 /opt/oracle
```

The rest of this runbook assumes the extracted directory is `/opt/oracle/instantclient_19_x`.

## 7. Set the Oracle library path

Set `LD_LIBRARY_PATH` so Kafka Connect can load the Oracle native libraries.

For the current shell session only (short-lived testing, with Connect started manually from the same
shell):

```bash
export LD_LIBRARY_PATH=/opt/oracle/instantclient_19_x:$LD_LIBRARY_PATH
```

If systemd manages Kafka Connect, make the setting persistent with a service override. **Treat this as
mandatory in production.** A shell `export` is lost on service restarts, reboots, patching and
failover. Kafka Connect would then restart without the Oracle native libraries, and the connector may
fail to load.

```bash
sudo systemctl edit confluent-kafka-connect
```

Add:

```ini
[Service]
Environment="LD_LIBRARY_PATH=/opt/oracle/instantclient_19_x"
```

Reload systemd:

```bash
sudo systemctl daemon-reload
```

## 8. Install the connector plugin

The plugin is what lets Kafka Connect recognize the connector class, load its code and start tasks.
Without it, Kafka Connect cannot create or run
`io.confluent.connect.oracle.xstream.cdc.OracleXStreamSourceConnector`.

In this single-node deployment, install the plugin on the Kafka Connect node where the connector will
run. If you later expand to a distributed Connect cluster, **install the same plugin on every worker**.
Any worker may be asked to start or restart the task during deployment, rebalance, failover, restart
or maintenance.

Download page:
<https://www.confluent.io/hub/confluentinc/kafka-connect-oracle-xstream-cdc-source>. If the
Confluent CLI isn't on the Connect node, download the package there and copy it over.

Install the latest version:

```bash
confluent connect plugin install confluentinc/kafka-connect-oracle-xstream-cdc-source:latest
```

Or pin a version:

```bash
confluent connect plugin install confluentinc/kafka-connect-oracle-xstream-cdc-source:1.0.0
```

## 9. Copy the Oracle JARs into the plugin directory

Copy these JARs from Instant Client into the connector plugin's `lib` directory:

| JAR | Required |
|-----|----------|
| `ojdbc8.jar` | Yes |
| `xstreams.jar` | Yes |
| `orai18n.jar` | Only for internationalization support |

```bash
export CONFLUENT_HOME=/opt/confluent
export XSTREAM_PLUGIN_DIR=$CONFLUENT_HOME/share/confluent-hub-components/confluentinc-kafka-connect-oracle-xstream-cdc-source/lib

cp /opt/oracle/instantclient_19_x/ojdbc8.jar   "$XSTREAM_PLUGIN_DIR"/
cp /opt/oracle/instantclient_19_x/xstreams.jar "$XSTREAM_PLUGIN_DIR"/

# Only if internationalization support is needed:
cp /path/to/orai18n.jar "$XSTREAM_PLUGIN_DIR"/
```

## 10. Restart Kafka Connect

Restart the worker so it loads the new plugin and the Oracle native libraries:

```bash
sudo systemctl restart confluent-kafka-connect
```

Internal certification testing showed the plugin appears after this restart, provided Instant Client
is staged correctly and on `LD_LIBRARY_PATH`.

## 11. Verify the connector plugin is available

```bash
curl -s http://localhost:8083/connector-plugins | jq
```

The output must include:

```
io.confluent.connect.oracle.xstream.cdc.OracleXStreamSourceConnector
```

If it doesn't, recheck:

- `LD_LIBRARY_PATH`
- the copied Oracle JAR files
- that the Connect restart finished
- the plugin installation path

## 12. Create the connector configuration

Create `oracle-xstream-private.json`. A template is in
[`oracle-xstream-private.json`](oracle-xstream-private.json). Replace every placeholder with your values:

```json
{
  "name": "oracle-connector",
  "config": {
    "connector.class": "io.confluent.connect.oracle.xstream.cdc.OracleXStreamSourceConnector",
    "tasks.max": "1",
    "database.hostname": "<oracle-host>",
    "database.port": "1521",
    "database.user": "C##CFLTUSER",
    "database.password": "<password>",
    "database.dbname": "XE",
    "database.service.name": "XE",
    "database.pdb.name": "XEPDB1",
    "database.out.server.name": "XOUT",
    "topic.prefix": "cflt",
    "table.include.list": "ORDERMGMT.ORDERS,ORDERMGMT.ORDER_ITEMS",
    "schema.history.internal.kafka.bootstrap.servers": "localhost:9092",
    "schema.history.internal.kafka.topic": "__orcl-schema-changes.cflt",
    "confluent.topic.bootstrap.servers": "localhost:9092"
  }
}
```

Notes:

- `tasks.max` is `1` for this connector.
- On startup the connector takes a schema snapshot. Depending on the snapshot mode, it may also capture the current table contents before it switches to streaming.
- Table schema history is stored in a dedicated schema history topic.

## 13. Deploy the connector

```bash
curl -X POST \
  -H 'Content-Type: application/json' \
  --data @/home/ec2-user/oracle-xstream-private.json \
  http://localhost:8083/connectors
```

## 14. Validate startup

```bash
curl -s http://localhost:8083/connectors/oracle-connector/status | jq
```

The connector should move to `RUNNING`. On first start it captures schema information, then streams
changes from the configured XStream outbound server.

## 15. Functional validation

Once the connector is `RUNNING`:

1. Insert or update rows in a table from `table.include.list`.
2. Consume from the Kafka topic created for that table.
3. Check that snapshot records arrive first (if the snapshot mode includes data), followed by live change events as new changes are committed.

## 16. Operational notes

- Install the plugin on **every** Kafka Connect worker in a distributed cluster.
- Each connector instance captures tables from **a single PDB only**.
- Each XStream outbound server supports **only one attached client session at a time**.
- The connector supports **Oracle RAC**. With RAC, set `database.hostname` to the **SCAN address** and `database.service.name` to the **auto-created Oracle XStream service**, so the connector reaches the RAC instance that hosts the XStream components.

## 17. Troubleshooting

### 17.1 `libocijdbc...: libnsl.so.1: cannot open shared object file`

Install `libnsl` and create the compatibility symlink:

```bash
sudo dnf install -y libnsl
sudo ln -sf /usr/lib64/libnsl.so.2 /usr/lib64/libnsl.so.1
```

### 17.2 Connector plugin missing from `/connector-plugins`

Check that:

- Oracle Instant Client is extracted on the VM.
- `LD_LIBRARY_PATH` points to the Instant Client directory.
- `ojdbc8.jar` and `xstreams.jar` are in the connector plugin's `lib` directory.
- Kafka Connect was restarted after installation.

### 17.3 Connector can't attach to Oracle or XStream

Check:

- the Oracle hostname, port, service name, PDB name, connector user and outbound server name in the connector configuration
- that the Oracle DBA finished the XStream Out prerequisites
- with Oracle RAC, that the connector is reaching the RAC instance that hosts XStream

## 18. Completion criteria

The implementation is complete when all of these are true:

- [ ] The connector class appears in `/connector-plugins`.
- [ ] The connector deploys through the Connect REST API.
- [ ] The connector status is `RUNNING`.
- [ ] Snapshot and streaming records appear for the configured Oracle tables.

## 19. Handoff notes

Replace every placeholder in the commands and JSON before you run them, especially:

- Oracle host and port
- Oracle usernames and passwords
- database and service names
- Kafka bootstrap servers
- topic prefix
- schema history topic
- included table list

With those filled in, you can run this runbook step by step without changing the procedure.

## References

- [Oracle XStream CDC Source connector for Confluent Platform – Confluent documentation](https://docs.confluent.io/kafka-connectors/oracle-xstream-cdc-source/current/overview.html)
- [Quick Start for Oracle XStream CDC Source Connector for Confluent Platform](https://docs.confluent.io/kafka-connectors/oracle-xstream-cdc-source/current/getting-started.html)
- [Oracle XStream CDC Source connector on Confluent Hub](https://www.confluent.io/hub/confluentinc/kafka-connect-oracle-xstream-cdc-source)
