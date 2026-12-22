> **Archived:** not part of the workshop and not re-validated; may be outdated. See the [archive index](../README.md) for what replaces it, or start at the main [README](../../README.md).

# Load Testing Guide

This repository supports two kinds of load test. They answer different questions:

| Test | Question it answers | Where the load comes from |
|------|---------------------|---------------------------|
| **A. End-to-end CDC load** | How fast can changes flow from Oracle RAC → XStream Out → connector → Kafka? | Oracle inserts (`oracle-database/run-generate-heavy-cdc-load.sh`) |
| **B. Kafka cluster capacity** | How much can the 3-broker Kafka cluster absorb, independent of Oracle? | Synthetic producers (scripts in this directory) |

Run **B** first if you want a baseline. That way you know Kafka isn't the bottleneck when you measure **A**.

> Throughput numbers depend on the environment (VM shape, RAC shape, network, connector settings, row size). When you share results, record the hardware, configuration, workload and how you measured.

---

## A. End-to-End CDC Load (Oracle → Kafka)

```bash
# On a host with SQL*Plus and tnsnames.ora configured (see oracle-database/README.md)
cd oracle-database
ORDMGMT_PWD='<ordermgmt-password>' ./run-generate-heavy-cdc-load.sh 500000
```

Watch these in Grafana (**Oracle XStream CDC – Kafka Overview** dashboard):

- **Oracle XStream Connector Throughput**: records/sec read by the connector
- **Oracle XStream CDC Throughput**: messages/sec arriving on `racdb.*` topics
- **Consumer Group Lag**: if you attach a downstream consumer

Measure end-to-end latency by comparing the commit time in Oracle with the time the Kafka record arrives. Find the bottleneck by comparing connector records/sec with Kafka messages-in/sec. See [docs/PERFORMANCE-OPTIMIZATION.md](../../docs/PERFORMANCE-OPTIMIZATION.md) for connector, producer and JVM tuning.

---

## B. Kafka Cluster Capacity (synthetic load)

### Quick Start

```bash
# From project root

# Create test topic
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092,kafka2:29092,kafka3:29092 \
  --create --topic test-throughput --partitions 6 --replication-factor 3

# Single load: 5K events/sec, 1KB msg, 60 seconds
./load-testing/scripts/run-load-from-docker.sh test-throughput 5000 1024 60

# Step test: 5K → 10K → 25K → 50K → 75K → 100K events/sec
./load-testing/scripts/step-load-test.sh test-throughput 1024
```

### Load generation options

**Option 1: `kafka-producer-perf-test` (recommended)**

```bash
./load-testing/scripts/run-load-from-docker.sh <topic> <rate-events-per-sec> [message-size] [duration]

./load-testing/scripts/run-load-from-docker.sh test-throughput 5000 1024 60   # 5K/s, 1KB, 1min
./load-testing/scripts/run-load-from-docker.sh test-throughput 50000 1024 300 # 50K/s, 5min
```

**Option 2: Direct Docker command**

```bash
docker exec kafka1 kafka-producer-perf-test \
  --topic test-throughput \
  --num-records 300000 \
  --record-size 1024 \
  --throughput 5000 \
  --producer-props bootstrap.servers=kafka1:29092,kafka2:29092,kafka3:29092
```

**Option 3: CDC-like JSON payloads (Python)**

```bash
pip install confluent-kafka
python load-testing/scripts/json-producer.py test-throughput 5000 1024 60
```

### Step test plan

| Step | Rate (events/sec) | Message Size | Duration | Total Records |
|------|-------------------|--------------|----------|---------------|
| 1 | 5,000 | 1 KB | 2 min | 600,000 |
| 2 | 10,000 | 1 KB | 2 min | 1,200,000 |
| 3 | 25,000 | 1 KB | 2 min | 3,000,000 |
| 4 | 50,000 | 1 KB | 2 min | 6,000,000 |
| 5 | 75,000 | 1 KB | 2 min | 9,000,000 |
| 6 | 100,000 | 1 KB | 2 min | 12,000,000 |

**Between steps:** wait 30s and check that broker metrics have settled before raising the load.

---

## Metrics to Monitor

| Metric | PromQL | What to watch |
|--------|--------|---------------|
| **Messages in/sec** | `rate(kafka_server_brokertopicmetrics_messagesin_total{topic="<topic>"}[5m])` | Producer throughput |
| **Bytes in/sec** | `rate(kafka_server_brokertopicmetrics_bytesin_total{topic="<topic>"}[5m])` | Data volume |
| **Consumer lag** | `kafka_consumergroup_lag{job="kafka-exporter",topic="<topic>"}` | Downstream consumer falling behind |
| **Under-replicated partitions** | `kafka_server_replicamanager_underreplicatedpartitions` | Replication issues |

---

## Bottleneck Identification

| Symptom | Likely cause | Action |
|---------|--------------|--------|
| **Connector records/sec flat while Oracle load rises** | Connector / XStream throughput | Tune `max.batch.size`, `max.queue.size`, producer overrides; check XStream capture/apply state |
| **perf-test can't reach target rate** | Broker or producer saturation | Check broker CPU, disk I/O, network; add partitions or brokers |
| **High CPU on brokers** | Broker saturation | Add partitions, add brokers, enable compression |
| **Under-replicated partitions** | Disk/network issues | Check broker health, disk I/O |
| **Consumer lag growing** | Downstream consumer too slow | Scale consumer instances (up to the partition count) |

```bash
# Consumer group lag (for any downstream consumer you attach)
docker exec kafka1 kafka-consumer-groups --bootstrap-server kafka1:29092 \
  --group <consumer-group> --describe

# Topic partition count
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic test-throughput
```

---

## Sample Test Record (copy-paste)

```
Environment
  - Connector VM shape: ______   RAC shape: ______   Row size: ______
  - Connector settings changed from defaults: ______

Kafka capacity (synthetic)
  - Max sustained rate before broker saturation: _____ events/sec

End-to-end CDC
  - Rows inserted: ______   Duration: ______
  - Peak connector throughput: _____ records/sec
  - Bottleneck: [ ] Oracle/XStream  [ ] Connector  [ ] Kafka  [ ] Downstream consumer
```

---

## Files in This Directory

| File | Purpose |
|------|---------|
| `scripts/run-load-from-docker.sh` | Single synthetic load run |
| `scripts/step-load-test.sh` | Step test (5K→100K) |
| `scripts/kafka-load-generator.sh` | Wrapper (local or Docker) |
| `scripts/json-producer.py` | CDC-like JSON producer (optional) |

> **Downstream processing:** to test a stream processor (e.g. Flink or Kafka Streams) consuming the CDC topics, use the consumer-lag queries above and add that engine's own metrics (for example, backpressure and records in/out per second).
