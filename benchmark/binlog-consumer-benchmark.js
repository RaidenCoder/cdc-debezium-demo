/**
 * binlog-consumer-benchmark.js
 *
 * Same CDC path as consumer/consumer.js, but instrumented to measure:
 *   - end-to-end latency per event: (time we receive it) - (source commit ts_ms
 *     reported by Debezium, i.e. the actual MySQL commit time)
 *   - throughput: events/sec observed by this consumer
 *   - source DB load: this pipeline issues ZERO polling queries against
 *     MySQL -- it only reads the binlog stream via the Debezium connector.
 *
 * Run this BEFORE starting load-generator.js so it captures every event
 * from the moment writes begin. Stop it with Ctrl+C after the generator
 * finishes and events stop arriving; it prints a summary report.
 *
 * Usage: node binlog-consumer-benchmark.js
 */

const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "cdc-benchmark-consumer",
  brokers: ["localhost:29092"],
});

const consumer = kafka.consumer({ groupId: "cdc-benchmark-group" });

const latencies = [];
let firstEventAt = null;
let lastEventAt = null;
let eventCount = 0;

function summarize() {
  if (latencies.length === 0) {
    console.log("No events recorded -- nothing to summarize.");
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
  console.log("BINLOG-BASED CDC (Debezium) -- BENCHMARK REPORT");
  console.log("=".repeat(60));
  console.log(`Events observed:            ${eventCount}`);
  console.log(`Observation window:         ${windowSec.toFixed(2)}s`);
  console.log(`Throughput:                 ${throughput.toFixed(1)} events/sec`);
  console.log(`Latency (source commit -> consumer receipt):`);
  console.log(`  min:  ${min.toFixed(1)} ms`);
  console.log(`  avg:  ${avg.toFixed(1)} ms`);
  console.log(`  p50:  ${p50.toFixed(1)} ms`);
  console.log(`  p95:  ${p95.toFixed(1)} ms`);
  console.log(`  max:  ${max.toFixed(1)} ms`);
  console.log(`Polling queries issued against source MySQL: 0`);
  console.log("=".repeat(60));
}

async function run() {
  await consumer.connect();
  await consumer.subscribe({
    topic: "dbserver1.ecommerce.orders",
    fromBeginning: false,
  });

  console.log("Listening for CDC events on topic: dbserver1.ecommerce.orders");
  console.log("(Press Ctrl+C after load generation finishes to print the report)\n");

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const receivedAt = Date.now();

      try {
        const parsed = JSON.parse(message.value.toString());
        const payload = parsed.payload;
        if (!payload || !payload.source) return;

        // Debezium reports the MySQL commit time in payload.source.ts_ms
        const commitTs = payload.source.ts_ms;
        const latencyMs = receivedAt - commitTs;

        latencies.push(latencyMs);
        eventCount++;
        if (firstEventAt === null) firstEventAt = receivedAt;
        lastEventAt = receivedAt;

        if (eventCount % 200 === 0) {
          console.log(`  ${eventCount} events processed (last latency: ${latencyMs}ms)`);
        }
      } catch (err) {
        console.error("Failed to parse message:", err.message);
      }
    },
  });
}

process.on("SIGINT", async () => {
  console.log("\nShutting down consumer...");
  summarize();
  await consumer.disconnect();
  process.exit(0);
});

run().catch(async (err) => {
  console.error("Consumer error:", err);
  await consumer.disconnect();
  process.exit(1);
});
