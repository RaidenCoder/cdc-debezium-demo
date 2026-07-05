/**
 * downstream-service.js
 *
 * Stand-in "downstream microservice" that the polling-based control
 * implementation pushes detected changes to via HTTP, so the comparison
 * is apples-to-apples: both pipelines end with an event arriving at a
 * downstream consumer, just via different detection mechanisms.
 *
 * Usage: node downstream-service.js
 */

const express = require("express");
const app = express();
app.use(express.json());

let received = 0;

app.post("/events", (req, res) => {
  received++;
  if (received % 200 === 0) {
    console.log(`Downstream service received ${received} events so far`);
  }
  res.sendStatus(200);
});

app.get("/count", (req, res) => {
  res.json({ received });
});

const PORT = 4000;
app.listen(PORT, () => {
  console.log(`Downstream microservice stand-in listening on port ${PORT}`);
});
