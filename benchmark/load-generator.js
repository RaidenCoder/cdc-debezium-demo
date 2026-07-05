/**
 * load-generator.js
 *
 * Writes a controlled stream of INSERT/UPDATE operations to the `orders`
 * table so we can measure, end-to-end, how long it takes for each write
 * to be observed downstream via (a) binlog-based CDC and (b) polling.
 *
 * Usage:
 *   TOTAL_OPS=2000 RATE_PER_SEC=100 node load-generator.js
 *
 * Output:
 *   write-log.jsonl  -> one JSON line per write: { id, op, sentAt }
 *   sentAt is Date.now() in ms, captured immediately after the query
 *   resolves (i.e. as close as possible to the actual commit).
 */

const mysql = require("mysql2/promise");
const fs = require("fs");

const TOTAL_OPS = parseInt(process.env.TOTAL_OPS || "2000", 10);
const RATE_PER_SEC = parseInt(process.env.RATE_PER_SEC || "100", 10);
const DELAY_MS = 1000 / RATE_PER_SEC;

const PRODUCTS = ["Laptop", "Phone", "Headphones", "Monitor", "Keyboard", "Mouse", "Webcam"];
const STATUSES = ["pending", "confirmed", "shipped", "delivered", "cancelled"];

function randOf(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

async function main() {
  const conn = await mysql.createConnection({
    host: "127.0.0.1",
    port: 3307,
    user: "root",
    password: "root",
    database: "ecommerce",
  });

  const logStream = fs.createWriteStream("write-log.jsonl", { flags: "w" });

  console.log(`Starting load generation: ${TOTAL_OPS} ops at ~${RATE_PER_SEC}/sec (${DELAY_MS.toFixed(1)}ms interval)`);
  console.log("Mix: 70% INSERT, 30% UPDATE (of previously inserted rows)");

  const insertedIds = [];
  const startTime = Date.now();
  let completed = 0;

  for (let i = 0; i < TOTAL_OPS; i++) {
    const doUpdate = insertedIds.length > 0 && Math.random() < 0.3;

    if (doUpdate) {
      const id = randOf(insertedIds);
      const newStatus = randOf(STATUSES);
      await conn.execute("UPDATE orders SET status = ? WHERE id = ?", [newStatus, id]);
      const sentAt = Date.now();
      logStream.write(JSON.stringify({ id, op: "u", sentAt }) + "\n");
    } else {
      const product = randOf(PRODUCTS);
      const quantity = Math.ceil(Math.random() * 5);
      const price = (Math.random() * 900 + 20).toFixed(2);
      const [result] = await conn.execute(
        "INSERT INTO orders (product, quantity, price, status) VALUES (?, ?, ?, 'pending')",
        [product, quantity, price]
      );
      const sentAt = Date.now();
      const id = result.insertId;
      insertedIds.push(id);
      logStream.write(JSON.stringify({ id, op: "c", sentAt }) + "\n");
    }

    completed++;
    if (completed % 200 === 0) {
      console.log(`  ${completed}/${TOTAL_OPS} writes issued...`);
    }

    await new Promise((res) => setTimeout(res, DELAY_MS));
  }

  const elapsedSec = (Date.now() - startTime) / 1000;
  logStream.end();
  await conn.end();

  console.log("-".repeat(60));
  console.log(`Load generation complete.`);
  console.log(`Total writes: ${TOTAL_OPS}`);
  console.log(`Elapsed: ${elapsedSec.toFixed(2)}s`);
  console.log(`Actual write rate achieved: ${(TOTAL_OPS / elapsedSec).toFixed(1)} writes/sec`);
  console.log(`Write log saved to write-log.jsonl`);
}

main().catch((err) => {
  console.error("Load generator failed:", err);
  process.exit(1);
});
