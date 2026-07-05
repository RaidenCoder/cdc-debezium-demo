/**
 * polling-cdc-benchmark.js
 *
 * The "control" strategy: a naive polling-based change-detector, of the
 * kind you'd write before reaching for binlog-based CDC. It repeatedly
 * queries MySQL for rows whose created_at/updated_at is newer than the
 * last poll, then forwards each detected change to the downstream
 * microservice stand-in over HTTP -- mirroring what the Debezium/Kafka
 * pipeline does, but via polling instead of reading the binlog.
 *
 * Instrumented to measure the same things as binlog-consumer-benchmark.js,
 * PLUS the metric that actually differentiates the two approaches:
 * how many queries this strategy has to issue against the source database
 * regardless of whether anything changed.
 *
 * Run this BEFORE load-generator.js, against a database in the same state,
 * so the comparison window is equivalent.
 *
 * Usage: POLL_INTERVAL_MS=500 node polling-cdc-benchmark.js
 */

const mysql = require("mysql2/promise");
const axios = require("axios");

const POLL_INTERVAL_MS = parseInt(process.env.POLL_INTERVAL_MS || "500", 10);
const DOWNSTREAM_URL = "http://localhost:4000/events";

const latencies = [];
let firstEventAt = null;
let lastEventAt = null;
let eventCount = 0;
let pollQueryCount = 0;
let lastCheckpointSec = 0; // epoch SECONDS, so the first poll picks up everything

async function poll(conn) {
  pollQueryCount++;
  // Pull epoch milliseconds directly out of MySQL via UNIX_TIMESTAMP so we
  // never let the driver convert TIMESTAMP columns to JS Date objects --
  // that conversion depends on an assumed timezone and silently corrupts
  // latency math if the driver's assumption doesn't match the MySQL
  // server's timezone (this bit us: a 5.5hr / 19,800,000ms offset, which
  // is exactly the IST/UTC difference).
  const [rows] = await conn.execute(
    `SELECT id,
            UNIX_TIMESTAMP(updated_at) * 1000 AS updated_ms,
            UNIX_TIMESTAMP(created_at) * 1000 AS created_ms
     FROM orders
     WHERE updated_at > FROM_UNIXTIME(?) OR created_at > FROM_UNIXTIME(?)
     ORDER BY updated_at ASC`,
    [lastCheckpointSec, lastCheckpointSec]
  );

  if (rows.length === 0) return;

  const receivedAt = Date.now();
  for (const row of rows) {
    const changeTsMs = Number(row.updated_ms);
    const latencyMs = receivedAt - changeTsMs;

    latencies.push(latencyMs);
    eventCount++;
    if (firstEventAt === null) firstEventAt = receivedAt;
    lastEventAt = receivedAt;

    try {
      await axios.post(DOWNSTREAM_URL, { id: row.id, updated_ms: changeTsMs });
    } catch (err) {
      console.error("Failed to forward event downstream:", err.message);
    }

    if (eventCount % 200 === 0) {
      console.log(`  ${eventCount} changes detected via polling (last latency: ${latencyMs}ms)`);
    }
  }

  const newestMs = rows.reduce((max, r) => {
    const t = Number(r.updated_ms);
    return t > max ? t : max;
  }, lastCheckpointSec * 1000);
  lastCheckpointSec = Math.floor(newestMs / 1000);
}

function summarize() {
  if (latencies.length === 0) {
    console.log("No changes detected -- nothing to summarize.");
    return;
  }
  const sorted = [...latencies].sort((a, b) => a - b);
  const sum = sorted.reduce((a, b) => a + b, 0);
  const avg = sum / sorted.length;
  const p50 = sorted[Math.floor(sorted.length * 0.5)];
  const p95 = sorted[Math.floor(sorted.length * 0.95)];
  const max = sorted[sorted.length - 1];
  const min = sorted[0];
  const windowSec = (lastEventAt - firstEventAt) / 1000;
  const throughput = windowSec > 0 ? eventCount / windowSec : eventCount;

  console.log("\n" + "=".repeat(60));
  console.log("POLLING-BASED CHANGE DETECTION -- BENCHMARK REPORT (control)");
  console.log("=".repeat(60));
  console.log(`Changes detected:           ${eventCount}`);
  console.log(`Observation window:         ${windowSec.toFixed(2)}s`);
  console.log(`Throughput:                 ${throughput.toFixed(1)} events/sec`);
  console.log(`Latency (row change -> detection):`);
  console.log(`  min:  ${min.toFixed(1)} ms`);
  console.log(`  avg:  ${avg.toFixed(1)} ms`);
  console.log(`  p50:  ${p50.toFixed(1)} ms`);
  console.log(`  p95:  ${p95.toFixed(1)} ms`);
  console.log(`  max:  ${max.toFixed(1)} ms`);
  console.log(`Poll interval configured:   ${POLL_INTERVAL_MS} ms`);
  console.log(`Polling queries issued against source MySQL: ${pollQueryCount}`);
  console.log(`  (this is load on the source DB with ZERO relation to how`);
  console.log(`   much data actually changed -- it runs at this rate even`);
  console.log(`   if nothing changes at all)`);
  console.log("=".repeat(60));
}

async function main() {
  const conn = await mysql.createConnection({
    host: "127.0.0.1",
    port: 3307,
    user: "root",
    password: "root",
    database: "ecommerce",
  });

  console.log(`Polling every ${POLL_INTERVAL_MS}ms for changes to the orders table...`);
  console.log("(Press Ctrl+C after load generation finishes to print the report)\n");

  const interval = setInterval(() => {
    poll(conn).catch((err) => console.error("Poll error:", err.message));
  }, POLL_INTERVAL_MS);

  process.on("SIGINT", async () => {
    clearInterval(interval);
    console.log("\nShutting down poller...");
    summarize();
    await conn.end();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error("Polling CDC benchmark failed:", err);
  process.exit(1);
});
