# Screenshots

| File | What it shows | Source |
|------|---------------|--------|
| `grafana-cdc-operations-overview.png` | **Oracle XStream CDC - Operations** dashboard (top): health, per-hop throughput and latency during the 200K-row load test and failovers A, C, D | Reference deployment (real RAC) |
| `grafana-cdc-operations-load-and-failovers.png` | Full Operations dashboard for the same window | Reference deployment (real RAC) |
| `grafana-cdc-operations-failover.png` | Full Operations dashboard during the unplanned instance abort (scenario B) | Reference deployment (real RAC) |
| `grafana-cdc-failover-rac-row.png` | RAC and failover row during the unplanned instance abort (scenario B) | Reference deployment (real RAC) |
| `grafana-kafka-overview.png` | **Kafka Overview** dashboard: JVM CPU/heap, targets, topic and connector throughput during a 150K-row load | Reference deployment (real RAC) |

All Operations dashboard screenshots come from the [reference deployment](../docs/REFERENCE-DEPLOYMENT.md) on a real 2-node RAC; times are IST (UTC+5:30). They show instance numbers, connector and topic names only: no hostnames, IPs or OCIDs.

The older Kafka Overview capture, OCI DB System screenshots and placeholders moved to [`archive/screenshots/`](../archive/screenshots/) with the guide that used them.

Before adding new screenshots, redact OCIDs, compartment names, IPs, hostnames and tenancy or customer names.
