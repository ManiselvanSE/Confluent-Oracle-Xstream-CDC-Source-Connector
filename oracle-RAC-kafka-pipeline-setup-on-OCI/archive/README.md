# Archive

Material moved here to keep the workshop simple. **None of it is needed to run the lab.** Start with the main [README](../README.md) and [Getting Started](../docs/GETTING-STARTED.md).

Everything was moved, not deleted, with its git history intact (`git log --follow <file>`). Folder layout mirrors the original paths.

| Archived file | Why it's here | Use instead |
|---------------|---------------|-------------|
| `PROJECT_GUIDE.md` | Duplicate documentation map | Main [README](../README.md) table of contents |
| `docs/IMPLEMENTATION-GUIDE.md` | Earlier end-to-end guide, overlaps Getting Started, includes bare-metal migration | [Getting Started](../docs/GETTING-STARTED.md) |
| `docs/EXECUTION-GUIDE.md` | Legacy standalone install (Confluent Platform on the VM, `admin-commands/` scripts that aren't in the repo) | [Getting Started](../docs/GETTING-STARTED.md) |
| `docs/OCI-VM-SETUP.md` | VCN/VM steps, superseded | [Getting Started › Phases 1 and 3](../docs/GETTING-STARTED.md#phase-1-network) |
| `screenshots/grafana-cdc-overview-original.png` | Kafka Overview capture from the original lab environment (CPU/heap panels empty because of a since-fixed metric-name bug) | [screenshots/grafana-kafka-overview.png](../screenshots/grafana-kafka-overview.png) |
| `docs/OCI-DB-SYSTEM-SETUP.md` (+ `screenshots/oci-db-system-*`) | Redacted Console screenshots of an earlier DB System | [Getting Started › Phase 2](../docs/GETTING-STARTED.md#phase-2-oracle-rac-db-system) |
| `docs/VALIDATION.md` | RAC check via an external script | [Getting Started › 3.4](../docs/GETTING-STARTED.md#34-test-connectivity-to-rac-once-phase-2-is-done), [`17-rac-xstream-placement.sql`](../oracle-database/17-rac-xstream-placement.sql) |
| `docs/DEMO.md` | Presenter script with legacy paths | [Getting Started › Phase 6](../docs/GETTING-STARTED.md#phase-6-verify-end-to-end), README demo section |
| `docker/MIGRATION.md`, `docker/scripts/complete-migration-on-vm.sh` | Single-broker → Docker migration (one-off) | [`deploy-connector.sh`](../docker/scripts/deploy-connector.sh) |
| `docker/xstream-connector-docker.json.example` | Duplicate connector template | [`xstream-connector/`](../xstream-connector/) templates |
| `xstream-connector/oracle-xstream-rac-connector.properties.example` | Standalone Connect (properties), not used by the Docker lab | JSON templates in [`xstream-connector/`](../xstream-connector/) |
| `oracle-database/07`, `13`, `14`, `15`, `run-generate-cdc-throughput.sh` | Extra data generators and an onboarding note made obsolete by running `12` before `06` | [`16` + `run-generate-heavy-cdc-load.sh`](../oracle-database/), [`11-add-table-to-cdc.sql`](../oracle-database/11-add-table-to-cdc.sql) |
| `load-testing/` | Synthetic Kafka producer step tests (not part of the tested flow) | Heavy Oracle load + [reference results](../docs/REFERENCE-DEPLOYMENT.md#throughput) |
| `monitoring/README-original.md` | First monitoring README (brokers/Connect/Schema Registry/Kafka Exporter only, pre-validation) | [monitoring/README.md](../monitoring/README.md) (observability setup from scratch) |
| `monitoring/docs/GRAFANA-DASHBOARD-README.md`, `CDC-THROUGHPUT-METRICS.md` | Older Kafka Overview / throughput docs | [OPERATIONAL-MONITORING.md](../monitoring/docs/OPERATIONAL-MONITORING.md) |

These files were **not** re-validated in the [reference deployment](../docs/REFERENCE-DEPLOYMENT.md) and may contain outdated paths or versions.
