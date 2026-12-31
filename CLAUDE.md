# CLAUDE.md — kangarooz

A design-first, real-time FX trading analytics platform, designed for production. The goal of the project is
**architecture judgment**: every component exists because of a requirement, and every decision is recorded
with the alternative it rejected. Code exists to prove a design, not to ship a product.

## Architecture (the shape, not the tools)

- **A1 Hybrid paths:** a streaming path for alerts (Kappa) and a recompute path for reports (Lambda). ADR-001. The alert path never queries the lake; baselines reach it through Kafka (ADR-012).
- **A2 Log-first ingestion:** trade events in Redpanda are the source of truth. ADR-002.
- **A3 Lakehouse on object storage:** bronze → silver → gold in DuckLake (Postgres catalog, Parquet on S3-compatible storage). ADR-003, ADR-004.
- **A4 Two engines, sized from volume:** Spark for streaming, DuckDB for all analytics SQL. Scale up before scaling out. ADR-005.
- **A5 Exactly-once via a transactional sink:** bronze + silver + ingest ledger commit in one DuckLake transaction; alerts carry a deterministic `alert_id`.
- **A6 Regional cells** for data residency (design only).

Requirements and the constraint → decision trace: `docs/design/00-overview.md`.

## Where things are

- `docs/design/production-design.md` — why each function exists, sizing, latency budget, gaps. **Read this first.**
- `docs/design/phase-N-*.md` — one design doc per phase: questions, decisions, spike plan, results. **Source of truth.**
- `docs/design/research-*.md` — background research that feeds an ADR.
- `docs/adr/` — Architecture Decision Records.
- `schemas/` — Avro contracts (source of truth for messages).
- `app/services/<name>/` — one folder per running process: `trade_simulator`, `lake_ingest`, `alert_detector`, `gold_builder`, `baseline_builder`, `dashboard`. SQL sits in the service's `sql/` folder.
- `app/contracts` (topics, message format), `app/connections` (broker, lake, stream engine), `app/tools` (checks, grading, maintenance), `app/tests`. See `app/README.md`.
- `private/` — the owner's private notes. **Never read, edit or reference it.**

Run everything through `make` (see `make help`): `up`, `register`, `produce`, `stream`, `detect`, `grade`,
`lake-verify`, `gold`, `baselines`, `dashboard`, `compact`, `lake-ui`, `test`. Existing targets must keep working.

## Working rules

1. **Read the relevant phase doc before planning.** Plan first; every step must name the design question it answers.
2. **This is a spike, not a product.** Minimal code. No generalisation, no frameworks, no config layers, no polish.
   If a task answers no question in the phase doc, it is out of scope — say so instead of building it.
3. **Stop when the phase doc's checks pass.** Do not add features beyond the "Thin slice" or "Spike plan" scope.
4. **Design for production.** Every function needs a production reason: the requirement, and what breaks without it.
   Use the local stack (Docker Compose) to verify correctness: exactly-once, replay, crash recovery, precision and recall.
   **Never use the development machine as a benchmark:** no latency or throughput numbers from it in docs or decisions, and
   no tuning for it. Performance is argued from sizing and budgets, and proven by a load test in a production-like environment.
5. **Conventions:** UTC everywhere; pinned versions in `.env`; messages use the Confluent wire format;
   analytics read silver, never bronze; money stays decimal.
6. **Never commit, push or open a PR without asking.** Keep commits small: one per question answered.
7. **Code structure (ADR-011):** a service never imports another service; SQL goes in `.sql` files, not Python strings;
   name files by purpose, not by tool. Don't add a catch-all `shared/` folder or `domain`/`infrastructure` layers.
8. If the design looks wrong or a decision is missing, **stop and ask** rather than deciding silently.

## Current goal

The walking skeleton (M1–M4) is done. **Now: make alerts worth reading** (M5), without making them depend on the lake.

| Milestone | Status |
|---|---|
| M1 Ingest → lake (Phase 2) | Done |
| M2 Alerts (Phase 3 spike) | Done |
| **M3 Gold batch** — `make gold`: silver → `gold_pair_minute` | Done |
| **M4 Serving** — Metabase with one dashboard on `gold_pair_minute`, plus `docs/demo.md` | Done |
| **M5 Alert baselines** — `account_burst` compares a user with the whole market (ADR-012) | Done: 99% of `account_burst` alerts are real on simulated trades, a replay gives the same ones, and they survive a lake outage. ADR-012 accepted |

Scope and checks: `docs/design/phase-4-batch-serving-reconciliation.md`, sections "Thin slice" (M3–M4) and
"Spike: alert baselines (M5)". Both are done; the next milestone isn't chosen yet.

**Not now:** speed view, reconciliation, scheduler choice (ADR-007), backtests, `price_spike` and `volume_burst`,
notifier service, OpenTofu/AWS. Each comes back only when a design question needs it.
