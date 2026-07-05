# CDC Pipeline with Debezium + Kafka + MySQL

Change Data Capture (CDC) demo that streams every INSERT, UPDATE, and DELETE from MySQL into Kafka in real time using Debezium.

## Stack

- **MySQL 8.0** — source database
- **Kafka (KRaft)** — event streaming, no Zookeeper needed
- **Debezium 2.5** — reads MySQL binlog and publishes changes to Kafka
- **Kafka Connect** — runs the Debezium connector
- **Node.js** — consumes and logs CDC events

## How It Works

```
MySQL binlog → Debezium (Kafka Connect) → Kafka topic → Node.js consumer
```

Every change in MySQL gets published to a Kafka topic as a structured event with `before` and `after` states and an operation type (`c`, `u`, `d`, `r`).

## Prerequisites

- Docker + Docker Compose
- Node.js 18+
- curl

## Setup

**1. Start the stack**
```bash
docker compose up -d
```

Wait for all containers to be healthy (~5 min on first run due to MySQL initialization).

**2. Register the Debezium connector**
```bash
# Linux/Mac
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector.json

# Windows PowerShell
curl.exe -X POST http://localhost:8083/connectors -H "Content-Type: application/json" --data-binary "@connector.json"
```

**3. Verify the connector is running**
```bash
curl http://localhost:8083/connectors/mysql-connector/status
```
Look for `"state":"RUNNING"` in both the connector and task.

**4. Start the consumer**
```bash
cd consumer
npm install
npm start
```

**5. Make changes in MySQL and watch them stream**
```bash
docker exec -it cdc-debezium-demo-mysql-1 mysql -uroot -proot ecommerce
```

```sql
INSERT INTO orders (product, quantity, price, status) VALUES ('Keyboard', 1, 49.99, 'pending');
UPDATE orders SET status = 'shipped' WHERE id = 1;
DELETE FROM orders WHERE id = 2;
```

You'll see each change appear in the consumer terminal instantly.

## Project Structure

```
cdc-debezium-demo/
├── consumer/
│   ├── consumer.js          # Node.js Kafka consumer
│   └── package.json
├── database/
│   └── init.sql             # MySQL schema + seed data
├── debezium/
│   └── mysql-connector.json # Debezium connector config (reference)
├── connector.json           # Connector registration payload
└── docker-compose.yml
```

## CDC Event Format

Each Kafka message contains a `payload` with:

| Field | Description |
|-------|-------------|
| `op` | Operation: `c` (insert), `u` (update), `d` (delete), `r` (snapshot) |
| `before` | Row state before the change (`null` for inserts) |
| `after` | Row state after the change (`null` for deletes) |
| `source` | Metadata: binlog file, position, timestamp, server ID |

## Benchmark: Binlog CDC vs. Polling-Based Change Detection

To validate the design decision to use binlog-based CDC instead of a simpler
polling-based approach, this repo includes an instrumented benchmark harness
(see [`benchmark/`](./benchmark)) that runs both strategies against identical
write workloads and measures latency, throughput, and load on the source
database.

**Setup:** 2,000 writes (70% insert / 30% update) issued at ~100 ops/sec
against the `orders` table, once against each pipeline:
1. **Binlog CDC** — this project's stack (Debezium → Kafka → Node.js consumer)
2. **Polling control** — a naive poller checking `orders` every 500ms for rows
   newer than the last check, forwarding changes to a downstream HTTP service

### Results

| Metric | Polling (500ms interval) | Binlog CDC (Debezium) |
|---|---|---|
| Changes detected | 484 | 1,906 |
| Observation window | 70.9s | 60.3s |
| Throughput | 6.8 events/sec | **31.6 events/sec** |
| Latency — p50 | 344 ms | 868 ms |
| Latency — p95 | 509 ms | 1,320 ms |
| **Queries issued against source MySQL** | **148** | **0** |

### Findings

- **Source-database load: binlog CDC issues zero queries against MySQL to
  detect changes, versus 148 for the polling control.** This is the core
  structural advantage of log-based CDC — it holds regardless of data
  volume or hardware, since Debezium reads the binlog stream directly rather
  than repeatedly querying the table.
- **Throughput: binlog CDC sustained ~4.6x higher throughput** (31.6 vs. 6.8
  events/sec) under identical write load. Polling's throughput is inherently
  capped by its poll interval (a 500ms interval can check at most twice a
  second, independent of how fast the source actually changes), while
  binlog CDC has no such ceiling.
- **Latency — an important caveat:** binlog CDC showed *higher* observed
  latency (p50 868ms vs. 344ms for polling) in this run. Diagnosing this
  revealed that on a single-host Docker setup, Kafka Connect's JVM was
  competing for CPU with MySQL and Kafka under sustained write load, causing
  the consumer to fall behind and drain a backlog — a resource-contention
  bottleneck in this deployment, not a property of binlog-based CDC itself.
  This is a useful reminder that log-based CDC's advantages are structural
  (query load, scalability) rather than an automatic latency win on
  constrained hardware.

See [`benchmark/README.md`](./benchmark/README.md) for exact methodology and
instructions to reproduce these numbers locally.

## Resetting

```bash
docker compose down -v   # wipes all volumes and data
docker compose up -d
```

Re-register the connector after every reset.