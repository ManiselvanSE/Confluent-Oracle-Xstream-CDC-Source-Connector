# Connector Configuration

This project uses the **Docker 3-broker cluster** with Kafka Connect REST API deployment.

## Setup

1. Copy the template, then edit the copy (it is git-ignored so credentials are never committed):
   ```bash
   cp xstream-connector/oracle-xstream-rac-docker.json.example xstream-connector/oracle-xstream-rac-docker.json
   ```
   Set in `xstream-connector/oracle-xstream-rac-docker.json`:
   - `database.password` – c##cfltuser password
   - `database.hostname` – RAC SCAN hostname
   - `database.service.name` – from `SELECT network_name FROM gv$SERVICES WHERE NAME LIKE '%XOUT%';` (escape `$` as `\\$`)

2. Deploy: `./docker/scripts/deploy-connector.sh` (Avro mode: `./docker/scripts/deploy-connector.sh xstream-connector/oracle-xstream-rac-docker-avro.json`)

## Config Formats

| File | Use case |
|------|----------|
| `oracle-xstream-rac-docker.json.example` | Docker / REST API deployment template (copy to `oracle-xstream-rac-docker.json`) |
| `oracle-xstream-rac-docker-avro.json.example` | Avro mode (Schema Registry, topic prefix `racdb_avro`) for the PostgreSQL JDBC sink; see [downstream/README.md](../downstream/README.md#option-b-jdbc-sink-connector-avro-mode) |

Both examples include throughput-optimized settings (see [docs/PERFORMANCE-OPTIMIZATION.md](../docs/PERFORMANCE-OPTIMIZATION.md)).

## Snapshot Modes

| Mode | Use case |
|------|----------|
| `initial` | First run: full snapshot + streaming |
| `no_data` | Streaming only; requires schema history from prior run |
| `recovery` | Rebuild schema history when topic is missing/corrupt |
