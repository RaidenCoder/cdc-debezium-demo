const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "orders-cdc-consumer",
  brokers: ["localhost:29092"],
});

const consumer = kafka.consumer({ groupId: "orders-cdc-group" });

function logEvent(payload) {
  const { op, before, after } = payload;

  console.log("-".repeat(60));

  switch (op) {
    case "c":
      console.log("[INSERT] New order created:");
      console.log(`  ID:       ${after.id}`);
      console.log(`  Product:  ${after.product}`);
      console.log(`  Quantity: ${after.quantity}`);
      console.log(`  Price:    $${after.price}`);
      console.log(`  Status:   ${after.status}`);
      break;

    case "u":
      console.log(`[UPDATE] Order modified (ID: ${after.id}):`);
      for (const field of Object.keys(after)) {
        const oldVal = before[field];
        const newVal = after[field];
        if (oldVal !== newVal) {
          console.log(`  ${field.padEnd(10)}: ${oldVal} -> ${newVal}`);
        }
      }
      break;

    case "d":
      console.log("[DELETE] Order removed:");
      console.log(`  ID:      ${before.id}`);
      console.log(`  Product: ${before.product}`);
      break;

    case "r":
      console.log(`[SNAPSHOT] Existing order (ID: ${after.id}): ${after.product}`);
      break;

    default:
      console.log(`[UNKNOWN op=${op}]`, JSON.stringify(payload, null, 2));
  }
}

async function run() {
  await consumer.connect();
  await consumer.subscribe({
    topic: "dbserver1.ecommerce.orders",
    fromBeginning: true,
  });

  console.log("Listening for CDC events on topic: dbserver1.ecommerce.orders");
  console.log("=".repeat(60));

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;

      try {
        const parsed = JSON.parse(message.value.toString());
        const payload = parsed.payload;
        logEvent(payload);
      } catch (err) {
        console.error("Failed to parse message:", err.message);
      }
    },
  });
}

run().catch(async (err) => {
  console.error("Consumer error:", err);
  await consumer.disconnect();
  process.exit(1);
});