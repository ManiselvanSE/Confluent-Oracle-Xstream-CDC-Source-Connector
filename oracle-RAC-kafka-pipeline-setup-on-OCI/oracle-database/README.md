# Oracle Database Scripts

SQL scripts for configuring Oracle RAC for XStream CDC. Run **in order** (01 → 14).

| # | Script | Purpose |
|---|--------|---------|
| 01 | `01-create-sample-schema.sql` | ORDERMGMT schema and tables |
| 02 | `02-enable-xstream.sql` | Enable XStream replication |
| 03 | `03-supplemental-logging.sql` | Supplemental logging for CDC |
| 04 | `04-create-xstream-users.sql` | XStream admin and connect users (prompts for passwords) |
| 04b | `04b-grant-ordermgmt-select.sql` | **Required:** SELECT on ORDERMGMT tables for `c##cfltuser` |
| 05 | `05-load-sample-data.sql` | Sample data for ORDERMGMT |
| 06 | `06-create-outbound-ordermgmt.sql` | XStream Out outbound server |
| 07 | `07-produce-orders-procedure.sql` | Test data generation |
| 08 | `08-verify-xstream-outbound.sql` | Verify outbound configuration |
| 09 | `09-check-and-start-xstream.sql` | Check/start capture and apply |
| 10 | `10-teardown-xstream-outbound.sql` | Drop outbound (teardown) |
| 11 | `11-add-table-to-cdc.sql` | Add new table to existing CDC |
| 12–14 | MTX_TRANSACTION_ITEMS | Table creation and onboarding |
| 15–16 | `15-generate-cdc-throughput.sql`, `16-generate-heavy-cdc-load.sql` | Load generation (run via `run-generate-*.sh`) |
| 17 | `17-rac-xstream-placement.sql` | RAC: which instance owns the XStream queue, capture, outbound and service |
| 18 | `18-failover-marker-load.sql` | RAC failover lab: sequenced, resumable marker inserts (run via `run-failover-marker-load.sh`) |
| 19 | `19-create-monitoring-user.sql` | Read-only `c##cdc_monitor` user for the Oracle exporter ([operational monitoring](../monitoring/docs/OPERATIONAL-MONITORING.md)) |

See [../docs/RAC-FAILOVER-LAB.md](../docs/RAC-FAILOVER-LAB.md) for the failover exercises that use scripts 17–18.

Connect as SYSDBA for most scripts. See [../docs/EXECUTION-GUIDE.md](../docs/EXECUTION-GUIDE.md) for detailed commands.
