# Active optional scrape targets

Prometheus loads every `*.yml` in this directory (`scrape_config_files` in `prometheus.yml`).
The start scripts for optional components copy their file from `../optional/` here and reload Prometheus:

| Component | Start script | File |
|-----------|--------------|------|
| Oracle exporter | `docker/scripts/start-oracle-exporter.sh` | `optional/oracle-exporter.yml` |
| Downstream consumer | `docker/scripts/start-downstream.sh` | `optional/cdc-consumer.yml` |

Copied files are git-ignored. To disable a target, delete its file and run `curl -X POST http://localhost:9090/-/reload`.
