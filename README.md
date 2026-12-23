# Confluent Oracle XStream CDC Source Connector – Lab

A hands-on lab that streams changes from Oracle Database 21c XE to Confluent Platform 8.x with the
Oracle XStream CDC Source connector, then back into Oracle with the JDBC sink connector. Terraform
builds the whole stack in Docker on one EC2 host.

## Oracle XStream licensing calculator

**[Launch the interactive Oracle XStream Licensing Calculator](https://maniselvanse.github.io/Confluent-Oracle-Xstream-CDC-Source-Connector/CP-oracle-xstream-licensing-calculator/)**

A reusable browser-based sizing aid for sales teams, solution engineers and customers. It estimates connector-license requirements from Oracle source database physical cores, processor core factors, environment tiers and CPU platforms.

See the [license sizer documentation](CP-oracle-xstream-licensing-calculator/README.md) for required customer inputs, calculation assumptions, worked examples and usage guidance.

| Directory | What it is |
|-----------|-----------|
| [`CP-oracle-xstream-licensing-calculator`](CP-oracle-xstream-licensing-calculator/) | Interactive Confluent Platform – Oracle XStream licensing calculator (open the live calculator above) |
| [`CP-Oracle-Xstream-Lab-Setup`](CP-Oracle-Xstream-Lab-Setup/) | The Terraform lab: deploy, explore, end-to-end demo |
| [`Oracle-Xstream-Connector-Sizing-Template`](Oracle-Xstream-Connector-Sizing-Template/) | Excel sizing template: connectors, Streams pool and redo checks per database |
| [`oracle-RAC-kafka-pipeline-setup-on-OCI`](oracle-RAC-kafka-pipeline-setup-on-OCI/) | Oracle RAC on OCI → Kafka with the XStream CDC connector (self-managed, Docker): RAC setup scripts, failover lab, idempotent PostgreSQL consumer, and Prometheus/Grafana operational monitoring (throughput, latency, failover detection, alert runbooks) |
| [`Oracle-XStream-CDC-Connector-Node-Implementation`](Oracle-XStream-CDC-Connector-Node-Implementation/) | Runbook: install and deploy the self-managed XStream CDC connector on a Confluent Platform 8 Kafka Connect node (Oracle Enterprise Linux 9): Instant Client, plugin install, connector config, validation and troubleshooting |
| [`oracle21c`](oracle21c/) | Placeholder, coming soon |

You need your own AWS account and EC2 host (`t3.xlarge`, 100 GB). It is billed while it runs, so
stop or terminate it when you're done.

## License

[MIT](LICENSE)
