# Screenshots

| File | What it shows | Source |
|------|---------------|--------|
| `grafana-cdc-operations-overview.png` | **Oracle XStream CDC - Operations** dashboard: health, per-hop throughput and latency during a RAC instance failover | Simulated metrics, real dashboard and recording rules |
| `grafana-cdc-operations-failover.png` | Full Operations dashboard, including the RAC/failover, errors and durability rows | Simulated metrics, real dashboard and recording rules |
| `grafana-cdc-overview.png` | **Kafka Overview** dashboard after a 500K-row heavy-load test | Reference OCI environment |
| `oci-db-system-info.png` | OCI DB System details (sensitive values redacted) | Reference OCI environment |
| `oci-db-system-nodes.png` | OCI DB System nodes, 2-node RAC (sensitive values redacted) | Reference OCI environment |
| `*-placeholder.svg` | Placeholders used before real screenshots were available | |

**Simulated vs real:** the Operations dashboard screenshots use a generated one-hour metric history (steady load, instance abort with XStream moving to instance 2, connector task restart, backlog catch-up, heavy-load test), processed by the repo's real recording rules and rendered by the repo's Grafana dashboard. Replace them with captures from your own [RAC failover lab](../docs/RAC-FAILOVER-LAB.md) run when available.

Before adding new screenshots, redact OCIDs, compartment names, IPs, hostnames and tenancy or customer names.
