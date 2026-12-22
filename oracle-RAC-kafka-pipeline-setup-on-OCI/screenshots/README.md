# Screenshots

| File | What it shows | Source |
|------|---------------|--------|
| `grafana-cdc-operations-overview.png` | **Oracle XStream CDC - Operations** dashboard (top): health, per-hop throughput and latency during the 200K-row load test and failovers A, C, D | Reference deployment (real RAC) |
| `grafana-cdc-operations-load-and-failovers.png` | Full Operations dashboard for the same window | Reference deployment (real RAC) |
| `grafana-cdc-operations-failover.png` | Full Operations dashboard during the unplanned instance abort (scenario B) | Reference deployment (real RAC) |
| `grafana-cdc-overview.png` | **Kafka Overview** dashboard after a 500K-row heavy-load test | Reference OCI environment |
| `oci-db-system-info.png` | OCI DB System details (sensitive values redacted) | Reference OCI environment |
| `oci-db-system-nodes.png` | OCI DB System nodes, 2-node RAC (sensitive values redacted) | Reference OCI environment |
| `*-placeholder.svg` | Placeholders used before real screenshots were available | |

All Operations dashboard screenshots come from the [reference deployment](../docs/REFERENCE-DEPLOYMENT.md) on a real 2-node RAC; times are IST (UTC+5:30). They show instance numbers, connector and topic names only: no hostnames, IPs or OCIDs.

Before adding new screenshots, redact OCIDs, compartment names, IPs, hostnames and tenancy or customer names.
