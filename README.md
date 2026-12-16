# Confluent Oracle XStream CDC Source Connector – Lab

A hands-on lab that streams changes from Oracle Database 21c XE to Confluent Platform 8.x with the
Oracle XStream CDC Source connector, then back into Oracle with the JDBC sink connector. Terraform
builds the whole stack in Docker on one EC2 host.

## Oracle XStream connector license sizer

**[Launch the interactive Oracle XStream License Sizer](https://maniselvanse.github.io/Confluent-Oracle-Xstream-CDC-Source-Connector/CP-xstream-license-sizer/)**

A reusable browser-based sizing aid for sales teams, solution engineers and customers. It estimates connector-license requirements from Oracle source database physical cores, processor core factors, environment tiers and CPU platforms.

See the [license sizer documentation](CP-xstream-license-sizer/README.md) for required customer inputs, calculation assumptions, worked examples and usage guidance.

| Directory | What it is |
|-----------|-----------|
| [`CP-xstream-license-sizer`](CP-xstream-license-sizer/) | Interactive Confluent Platform – Oracle XStream connector license sizer (open the live calculator above) |
| [`CP-Oracle-Xstream-Lab-Setup`](CP-Oracle-Xstream-Lab-Setup/) | The Terraform lab: deploy, explore, end-to-end demo |
| [`Oracle-Xstream-Connector-Sizing-Template`](Oracle-Xstream-Connector-Sizing-Template/) | Excel sizing template: connectors, Streams pool and redo checks per database |
| [`oracle21c`](oracle21c/) | Placeholder, coming soon |

You need your own AWS account and EC2 host (`t3.xlarge`, 100 GB). It is billed while it runs, so
stop or terminate it when you're done.

## License

[MIT](LICENSE)
