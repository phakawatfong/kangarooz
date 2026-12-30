# F1 — Design Overview

> Real-time FX trading analytics platform. A design-first portfolio project: the goal is
> **architecture judgment**, so every component is chosen deliberately and defended in an ADR.
> Code exists to prove a design, not to ship a product.

## 1. Problem & scope

Detect anomalous FX trades in near real time, and give analysts accurate historical views of
trading activity. The design is for production; the local Docker Compose stack only checks that the logic is correct
([production design](production-design.md): why each function exists, sizing, gaps).

**In scope:** synthetic FX trade stream, real-time anomaly alerts, analytical views,
detector grading against ground truth, infrastructure as code, optional read-only MCP server.

**Out of scope:** production uptime, real users, ML models (statistical rules first),
Kubernetes (scaling is argued on paper), a polished frontend.

## 2. Requirements

### Functional
- Synthetic FX producer with **labelled injected anomalies** and on-demand late / duplicate events.
- Real-time alerts on four anomaly types: fat finger, account burst (both built), price spike, volume burst (both deferred).
- Analytical views: per-pair OHLC / VWAP / volume, anomaly history, detector precision & recall.
- Rule backtesting by replaying history through the same streaming job (Kappa property).
- Optional: read-only MCP server with named tools.

### Constraints
- Open-source **or source-available**, self-hostable, no paid licences (Redpanda is BSL: say "source-available").
- Small operations team: every extra system must earn its place.
- The whole stack also starts locally with Docker Compose, for development and correctness checks only.
- Infrastructure as code with OpenTofu.

### Non-functional targets
| Dimension | Production target (drives the design) | Local development settings |
|---|---|---|
| Throughput | 1–5k trades/s sustained, 20k/s bursts | 500/s sustained, 20k/s bursts |
| Alert latency | p95 < 5 s trade → alert, shown by a load test | not measured |
| Analytics freshness | < 60 s, shown by a load test | not measured |
| Late events | accepted up to 30 s (watermark); later → batch layer corrects | same |
| Delivery | at-least-once + idempotent sink (dedupe on `trade_id`) | same |
| Redpanda retention | 7 days (replay / backtest window), RF=3 | 24 h, RF=1 |
| Schema | Avro, BACKWARD compatibility via Schema Registry | same |

## 3. Constraints → decisions (trace)

Design by constraint: every decision should trace back to a constraint or a sizing number,
not to "I know this tool". **For ADR-005 onwards, write the applicable constraints (step 1)
before listing any options**, then let them filter the alternatives.

| # | Constraint / number | What it forces | Decision | ADR |
|---|---|---|---|---|
| C1 | 1–5k trades/s sustained, 20k/s bursts: up to 432M trades a day, ~1.3 TB a month in the lake | Every job reads only what changed; the engine is sized from volume | DuckDB for SQL (a day is tens of GB); dedupe and gold limited to what changed (**gap**) | 003 |
| C2 | Open-source or source-available, no lock-in | Standard protocols: Kafka, S3, Parquet, SQL | Any product can be replaced by a managed one; Redpanda accepted as BSL (say "source-available"); OpenTofu over Terraform | 002, 004, 009 |
| C3 | Small operations team | Fewest services to run | Redpanda's built-in Schema Registry + Console; DuckLake's catalog is Postgres (no separate catalog service) | 002, 003, 004 |
| C4 | Alerts p95 < 5 s | A streaming path for alerts | Kappa for alerts; micro-batch latency is acceptable. To be shown by the [load test](production-design.md#3-alert-latency-budget-p95--5-s) | 001, 005 |
| C5 | Trades > 30 s late must still count in reports | Recompute after the watermark | Lambda for analytics: batch model over raw events | 001 |
| C6 | Analytics freshness ~60 s | A fresh but approximate view | Speed view; serving by use case | 001 |
| C7 | No acknowledged trade lost; duplicates possible | At-least-once + idempotent sink | Producer acks=all + idempotence; batch ledger makes lake writes exactly-once; silver insert-if-absent on `trade_id`, same transaction as bronze | 001, 003, 006 |
| C8 | Replay for rule backtesting | Durable, replayable log | Redpanda retention = replay window; Kappa replay | 001, 002 |
| C9 | Money values | Exact decimals, never floats | Avro `decimal(18,8)` (Protobuf/JSON rejected) | 002 |
| C10 | Schema evolution, compact messages | Enforced schemas with compatibility rules | Avro + Schema Registry, BACKWARD; `currency_pair` as string to avoid the enum trap | 002 |
| C11 | Dev ~500/s → **~2.5k rows per 5 s micro-batch**; production 1–5k/s → 5–25k rows | Tens of thousands of small files a day | Scheduled compaction (`make compact`); DuckLake data inlining only helps at low rates; Spark writes via `foreachBatch` → DuckDB | 003 |
| C12 | ~260 GB to 1.3 TB a month | Retention and storage tiers are design decisions | **Gap.** No retention rule yet for bronze and silver | 004 |
| C13 | Move between clouds without code changes | Same storage API everywhere | S3 API everywhere: Garage → S3 is config only | 004 |
| C14 | Regulatory: data residency per region | Region-scoped storage, retention controls | **Gap.** Partly covered: object lock / retention → S3 trigger. Residency (per-region buckets) still to design | 004 (009 / Phase 6) |
| C15 | Infrastructure as code with OpenTofu | Modules + environments | Pending | (009) |
| C16 | Alerts must be worth reading, and must not stop when the lake does | "Normal" per user, without a live lake query | Batch computes baselines and publishes them to Kafka (proposed, spike M5) | 012 |

ADRs in brackets are not written yet. ADR-012 is Proposed until its spike passes.

**Open gaps to close in later ADRs:** C14 data residency; hot currency pairs (ADR-008).

**One-line summary (constraint first):** "Alerts must arrive while someone can still act, reports must be exact even
when trades arrive late, and no trade may be lost. Those requirements give me a streaming path for alerts, a recompute path
for reports, and one replayable log behind both. I can show you what breaks if you remove any part."

## 4. Architecture

Decided in [ADR-001](../adr/ADR-001-overall-architecture.md): **Kappa for alerts, Lambda for analytics.**

```mermaid
flowchart LR
  APP["trade_simulator<br>(simulator + labelled injected anomalies)"] -->|"fx.trades (key = trade_id)"| MQ["Redpanda + Schema Registry<br>Avro · BACKWARD"]
  APP -->|"fx.trades.ground_truth"| MQ
  APP -.->|"production only, not in this build:<br>trade service DB + transactional outbox"| DB[("OLTP DB")]

  subgraph KAPPA["Alert path (Kappa)"]
    DET["alert_detector (Spark, own process)<br>fat_finger: stateless, append<br>account_burst: 10 s tumbling, 30 s watermark, update"]
    NOT["notifier<br>dedupe on alert_id · 60 s cooldown"]
  end
  subgraph EVAL["Rule evaluation (offline, not runtime)"]
    GRADE["grader<br>precision · recall · p95 latency"]
  end
  MQ -->|fx.trades| DET
  DET -->|"fx.alerts (key = alert_id)"| MQ
  MQ -.->|"replay = backtest (new rule_version)"| DET
  MQ -.->|fx.alerts| NOT --> AL["alert notification"]
  MQ -->|"fx.alerts + ground truth + fx.trades"| GRADE

  subgraph LAMBDA["Analytics path (Lambda)"]
    SINK["lake_ingest (Spark foreachBatch → DuckDB)<br>dedupe on trade_id"]
    LAKE[("DuckLake: Postgres catalog + Garage files<br>bronze · silver · ingest_batch<br>+ scheduled compaction")]
    ANOM[("anomaly_event")]
    BATCH["gold_builder (DuckDB SQL)<br>gold_pair_minute: exact, incl. late trades"]
    SPEED["speed view<br>(incremental micro-batch)"]
    BASE["baseline_builder (DuckDB SQL)<br>usual share per user"]
  end
  MQ -->|fx.trades| SINK --> LAKE
  MQ -.->|fx.alerts| ANOM
  LAKE --> BATCH
  LAKE -.-> SPEED
  LAKE --> BASE
  BASE -->|fx.baselines| MQ
  MQ -->|fx.baselines| DET
  ANOM -.-> BATCH
  BATCH --> BI["Metabase (DuckDB inside)<br>dashboard for analysts"]
  SPEED -.-> SS["serving speed"] -.-> RT["freshness dashboards / real-time app"]

  classDef planned stroke-dasharray: 5 5
  class DB,NOT,AL,ANOM,SPEED,SS,RT planned
```

Why each box exists: [production design](production-design.md). Solid boxes and arrows are built (Phases 1–4, thin slice). Dashed ones are designed but not built yet.

- **Alert path (Kappa):** the `alert_detector` reads `fx.trades` and writes `fx.alerts`, keyed by a deterministic `alert_id`. The `notifier` is designed but not built; it would dedupe on `alert_id` and apply a cooldown. Rule changes are backtested by replaying the log with a new `rule_version`.
- **Alert baselines (proposed, [ADR-012](../adr/ADR-012-alert-baselines.md)):** a batch job learns each user's usual share of trades from silver and publishes it to `fx.baselines`. The detector never queries the lake. Built as a spike, switched on with `--baselines`; the flat limit is still the default.
- **Rule evaluation (offline):** the `grader` scores the rules' alerts against the simulator's ground-truth labels (precision, recall, p95 latency). It is a measuring tool, not part of the alert path.
- **Analytics path (Lambda):** raw trades land as an immutable record, and a batch model recomputes exact results (late trades included). Landing the alerts too, and a speed view with fresh, approximate results, are designed but not built.
- **Serving by use case:** reports read batch (exact, stale until the next run). Freshness dashboards and the real-time app would read speed (fresh, approximate).
- **Deciding axis:** timeliness (alerts) vs completeness (reports).

**What runs when**

| Step | Trigger |
|---|---|
| Kafka → bronze + silver | Every 5 s, both in one transaction |
| Silver → gold | `make gold`, once or every 30 s |
| Kafka → alerts | Continuous |
| Silver → baselines | `make baselines`, once or hourly |
| Compaction | `make compact`, by hand or on a timer |

- **Production note:** trades originate in an OLTP service and reach the log via a transactional outbox (known improvement). The build is log-first, so it has no dual write.
- **Platform layer:** storage (Garage/S3) → open table format (DuckLake) → query engine (DuckDB).

## 5. Stack

| Layer | Choice | ADR |
|---|---|---|
| Broker + registry | Redpanda (built-in Schema Registry, Console) | ADR-002 |
| Encoding | Avro | ADR-002 |
| Stream processing | Spark Structured Streaming | ADR-005 |
| Table format + catalog | DuckLake (Postgres catalog) | ADR-003 |
| Object storage | S3-compatible: managed in production, Garage locally | ADR-004 |
| Batch + query | DuckDB | — |
| BI | Metabase, DuckDB driver | [phase 4, D6](phase-4-batch-serving-reconciliation.md) |
| IaC | OpenTofu | ADR-009 |

## 6. Phases

| Phase | Week | Doc | Theme | Key output |
|---|---|---|---|---|
| 1 | Wk 1 | [phase-1-ingestion-contract](phase-1-ingestion-contract.md) | Event contract + producer | Avro contracts, sizing, running producer |
| 2 | Wk 2 | [phase-2-lakehouse-storage](phase-2-lakehouse-storage.md) | Lakehouse layers | DuckLake on Garage, raw table |
| 3 | Wk 3 | [phase-3-stream-processing](phase-3-stream-processing.md) | Streaming semantics | Spark windows → alerts, precision/recall |
| 4 | Wk 4 | [phase-4-batch-serving-reconciliation](phase-4-batch-serving-reconciliation.md) | Lambda vs Kappa | Gold table, dashboard, alert baselines |
| 5 | Wk 5 | [phase-5-distribution-failure-iac](phase-5-distribution-failure-iac.md) | Distribution, failure, IaC | Failure walkthrough, OpenTofu |
| 6 | Wk 6–8 | [phase-6-synthesis-demo](phase-6-synthesis-demo.md) | Cost, security, MCP, synthesis | One-page architecture doc, demo |

## 7. Decision index

See [`../adr/README.md`](../adr/README.md). Background reading: [how real systems design real-time alerts](research-real-time-alerts.md).
