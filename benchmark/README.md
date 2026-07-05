# CDC Benchmark: Binlog-based (Debezium) vs Polling-based Change Detection

This folder contains a small benchmark harness that measures, on **your own
machine**, the difference between:

1. **Binlog-based CDC** (the main project) — Debezium reads the MySQL binlog
   and streams changes into Kafka.
2. **Polling-based change detection** (the control) — a naive poller that
   repeatedly queries `orders` for rows newer than the last check, and
   forwards changes to a downstream service over HTTP.

Both pipelines end at a downstream consumer, so the comparison is
apples-to-apples on the thing that actually matters: **how fast a write
becomes visible downstream, and how much load each approach puts on the
source database to achieve that.**

## Why you have to run this yourself

These numbers depend on your machine's CPU, disk, Docker resource limits,
and MySQL config. There is no honest way to hand you a benchmark number
without running it — so this harness is built to produce **real, reproducible
numbers in about 10 minutes**, which you can then put on your resume and
defend in an interview because you'll know exactly how they were measured.

## Setup

```bash
cd benchmark
npm install
```

Make sure the main docker-compose stack is up first (from the repo root):

```bash
docker compose up -d
```

Wait until Kafka, MySQL, and the Debezium connector are healthy, then
register the connector if you haven't already (see the main README).

## Run order (four terminals)

**Terminal 1 — downstream microservice stand-in** (used by the polling test):
```bash
node downstream-service.js
```

**Terminal 2 — polling-based control benchmark:**
```bash
POLL_INTERVAL_MS=500 node polling-cdc-benchmark.js
```
Let it run, then in **Terminal 3**, generate load:
```bash
TOTAL_OPS=2000 RATE_PER_SEC=100 node load-generator.js
```
Once the generator finishes and a few seconds pass with no new log lines in
Terminal 2, press **Ctrl+C** in Terminal 2 to print its report.

**Reset for the binlog test:** truncate the `orders` table and restart the
stack (or just let ids continue — latency/throughput numbers aren't affected
by starting ids). Then:

**Terminal 2 (reused) — binlog-based CDC benchmark:**
```bash
node binlog-consumer-benchmark.js
```
In **Terminal 3** again:
```bash
TOTAL_OPS=2000 RATE_PER_SEC=100 node load-generator.js
```
Once done, Ctrl+C in Terminal 2 to print its report.

## What each report tells you

Both reports print:
- **Throughput** — events/sec actually observed downstream
- **Latency** — time from the source-row change to the event arriving
  downstream (min / avg / p50 / p95 / max)
- **Source DB load** — for polling, the number of queries issued against
  MySQL regardless of whether anything changed; for binlog CDC, this is
  always **0**, since Debezium reads the binlog stream directly rather than
  querying the table.

The **source DB load** number is usually the most interesting one for an
interview: it's the concrete, structural reason binlog-based CDC scales
better than polling as data volume grows, independent of any single run's
throughput numbers.

## Honest ways to phrase this on your resume

Once you've run it and have real numbers, here's the kind of phrasing that's
both strong and defensible (fill in your actual measured values):

> "Benchmarked binlog-based CDC (Debezium/Kafka) against a polling-based
> control on identical write workloads; measured Xms avg end-to-end latency
> vs Yms for polling, with zero polling queries issued against the source
> database versus Z queries/sec for the polling approach."

Avoid phrasing like "X req/sec faster" without the methodology behind it —
if asked, you should be able to describe: the write mix (70/30 insert/update
here), the poll interval used, and how latency was measured (source commit
timestamp vs downstream receipt timestamp).

**Do not report numbers you have not actually run and observed on your own
machine.** Re-run a few times — Docker/local runs have noise — and report a
representative number (e.g., the median across 3 runs), not your single best
run.
