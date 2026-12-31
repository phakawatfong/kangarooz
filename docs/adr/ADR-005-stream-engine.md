# ADR-005: Stream engine — Spark Structured Streaming

Status: Accepted    Date: 2026-10-26    Owner: Kids

## Decision

**Spark Structured Streaming.** Alerts → `fx.alerts`; trades → `foreachBatch` → DuckDB → DuckLake.

## 1. Driving requirement

Stateful, windowed alerts at **p95 < 5 s** (C4), at 1–5k trades/s with 20k/s bursts (C1), run by a small team (C3), writing trades into DuckLake exactly once (C7).

Must-haves (both Spark and Flink pass):
- Keyed, windowed state (per pair, per user) with event time + watermarks (30 s lateness rule)
- Durable state + recovery (checkpoints)
- Replay from Kafka offsets (Kappa backtests, C8)

Spark meeting p95 < 5 s is an assumption until the [load test](../design/production-design.md#4-what-each-environment-can-prove) shows it. The [latency budget](../design/production-design.md#3-alert-latency-budget-p95--5-s) says what each step may use.

## 2. Alternatives considered

| | Spark Structured Streaming | Flink |
|---|---|---|
| Processing model, latency | Micro-batch, seconds | Per event, milliseconds |
| What you run | One job per service on a cluster manager or managed service; the same engine already runs ingest | JobManager + TaskManager(s), or a managed service |
| State and event time | Windows, watermarks, RocksDB state | Richest: timers, CEP (event patterns) |
| Python | First-class (PySpark) | PyFlink exists; the Java API is the mature one |
| Sink to DuckLake | `foreachBatch` → DuckDB, proven in the Phase 2 spike | No DuckLake connector; would need a custom sink |
| Batch layer | Same engine | Separate |

Dismissed early: Quix Streams (Python, no cluster, but young, and it would not reuse the proven Spark sink path).

## 3. Deciding axis

**Latency headroom vs cost of ownership.** Spark's micro-batch can fit inside the 5 s SLA, so Flink's millisecond latency buys nothing here. Spark also keeps the proven `foreachBatch` → DuckLake path with its one-transaction exactly-once, while Flink would need a custom sink. Familiarity breaks the tie.

The DuckLake Spark connector is append-only and immature, so Spark writes through `foreachBatch` → DuckDB, which keeps the one-transaction path.

## 4. What I gave up

- A latency floor set by the trigger interval; alerts arrive in batches per trigger
- Weaker stateful tooling than Flink: no native CEP, clunkier per-key timers
- More memory and slower restarts than a lighter stream library

## 5. What would change my mind

- The SLA drops below ~1 s
- Rules need event sequences, e.g. deposit → trade → withdraw within 10 min (CEP)
- Spark misses p95 < 5 s in the load test, or can't run the market-relative rule in [ADR-012](ADR-012-alert-baselines.md)
- A platform team that runs Flink becomes available

## Production review (2026-12-30)

The first version of this ADR used "one laptop" as a reason. Without it, the decision **holds, but not in local mode**.

- **Still true in production:** a 5 s target leaves room for micro-batches, and ingest needs the same engine for its exactly-once write.
- **Production shape:** the detector and ingest are separate, supervised jobs with their own resources and checkpoints on durable storage. Health means "a batch finished recently", not "the process is running".
- **If restart time breaks the target:** run a standby detector. Both copies produce the same `alert_id`, so the notifier drops the duplicates.
