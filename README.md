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

## Resetting

```bash
docker compose down -v   # wipes all volumes and data
docker compose up -d
```

Re-register the connector after every reset.