# Phase 4 — Batch Layer, Serving & Reconciliation (Week 4)

**Status:** thin slice done (M3–M4); the rest waits · **DDIA:** Ch 10, 12

## Goal
Build the Lambda analytics path and grade the detector against ground truth.

## Questions to answer
- Serving by use case (ADR-001): reports read batch, freshness dashboards read speed. How to label freshness, and how big the speed-vs-batch gap gets.
- Fired alerts vs batch labels vs ground truth — what each one means.
- Precision / recall using the Phase 1 matching rule; how much late data the stream missed.
- Backtesting a rule change by replaying history (Kappa property).
- Moving baselines for the rules deferred from Phase 3 (`price_spike`, `volume_burst`, and per-user `account_burst` to fix the whale false positives): keep them in streaming state, or compute them from silver and join them into the stream? The second couples the alert path to the batch path. `volume_burst` is also the hot-key example for ADR-008 (EUR/USD carries most trades).

## Open questions (design review, 2026-10-17)
- Batch model and serving views read **silver** (deduplicated), never bronze.
- Reconciliation measures the speed-vs-batch gap, i.e. how much late data the stream missed. What threshold would trigger widening the watermark?

## Decisions (ADRs)
- ADR-007 Lambda drift + reconciliation design (+ batch scheduler: cron vs Dagster vs Airflow)

## Thin slice (walking skeleton, M3–M4)

Finishes the walking skeleton: one thin example of the batch path and the serving path. Everything else in this phase waits.

**Questions this slice answers**
- **QB1. Is the batch path exact?** Gold recomputed from silver must include trades that arrived after the stream's 30 s watermark (the simulator's 40–120 s late group). This is the reason the Lambda path exists (ADR-001).
- **QS1. Can a BI tool serve the lake?** Metabase reading DuckLake as a separate DuckDB client, alongside the Spark writer (DuckLake's catalog allows several clients).

**Decisions (2026-12-26, before the build)**

| # | Decision | Why | Rejected |
|---|---|---|---|
| D1 | Full recompute: delete + insert in one DuckLake transaction | A rerun gives the same state. Readers see the old gold or the new gold, never half | Incremental: must track which minutes late trades touched |
| D2 | Check before commit: gold is compared with silver in the same transaction, and a mismatch rolls back | Ingest keeps writing silver, so a later check would compare two different snapshots and fail falsely. Bad gold is never published | A separate check after the commit |
| D3 | Store `quote_volume` (Σ rate × base_amount) as well as `vwap` | A VWAP can't be averaged. An hourly VWAP is Σ quote_volume / Σ volume | `vwap` only: roll-ups in the BI tool would be silently wrong |
| D4 | Open and close are ordered by `event_timestamp`, then `trade_id` | Timestamps are in ms, so ties happen, and a rerun could pick a different trade | Timestamp only |
| D5 | Two freshness labels: `refreshed_at` (the job ran) and "data through" (the latest minute in gold) | If ingest dies while gold keeps running, `refreshed_at` still looks fresh | `refreshed_at` only |
| D6 | Metabase with the DuckDB driver, lake attached `READ_ONLY` | DuckDB stays the OLAP engine. The driver documents DuckLake with a Postgres catalog, and an image exists for our DuckDB version | Superset: no documented DuckLake setup. Rill: native DuckLake, but a custom S3 endpoint is undocumented. Copying gold to Postgres: an OLTP engine doing OLAP work, plus a copy that can drift |
| D7 | The dashboard is created by a script | `make reset` wipes Metabase's own database, and the demo must be rebuildable | Building it by hand |

**Known limits of this slice:** the current minute is partial; injected anomalies stay in gold (exact, not cleaned), so highs, lows and volumes spike; volume is in base currency, so never sum it across pairs; Metabase admins can read the lake credentials (Phase 6 security).

**M3. Gold batch — `make gold`**
- One DuckDB SQL job: `silver_fx_trade` → `gold_pair_minute`, per `currency_pair` per minute of `event_timestamp` (UTC): open, high, low, close (by event time), VWAP = quote_volume / volume, volume = Σ(base_amount), quote_volume = Σ(rate × base_amount), trade_count, plus `refreshed_at`. `rate` is widened to `DECIMAL(38,8)` first: two `DECIMAL(18,8)` values overflow when multiplied in DuckDB.
- Simplest refresh: full recompute (data is small). Incremental refresh is a later design question, not part of this slice.
- `make gold ARGS="--every-sec 30"` reruns it in a plain loop. Every 60 s would miss the 60 s freshness target, because the ingest trigger, the lake write and the run itself come on top. No scheduler decision yet (ADR-007).
- **Checks:**
  - [x] Per pair and day, gold volume and trade count equal silver's
  - [x] A trade that arrived after the 30 s watermark appears in gold after the next run
  - [x] Runtime of `make gold` recorded against silver's row count

**M4. Serving — Metabase**
- Metabase in docker-compose, reading DuckLake through its DuckDB driver, with one dashboard on `gold_pair_minute`: close + VWAP and volume per pair, and the two freshness labels (D5). `make dashboard` creates it.
- Test the connection before building the dashboard. If it fails, stop and record why.
- `docs/demo.md`: the command sequence for the 2-minute demo (`make up` → `stream` → `detect` → `produce` → `gold` → `dashboard`, alerts in Console).
- **Checks:**
  - [x] Dashboard shows new minutes while `make produce` runs and `make gold` reruns
  - [x] Both freshness labels visible on the dashboard
  - [x] Any friction connecting Metabase to DuckLake recorded in Results (expected friction point)

**Deliberately not built:** the speed view, reconciliation, the scheduler decision (ADR-007), backtests, an alerts dashboard.

### Results (2026-12-26)

Real stack on the 16 GB laptop, 2.56M trades in silver by the end. Pinned: DuckDB 1.5.6, Metabase 0.65.2 with DuckDB driver 1.5.6.0.

**QB1: yes, the batch path is exact.**
- Every refresh matched silver per pair and day, inside its own transaction, while ingest kept writing.
- DuckLake time travel compared older gold versions with the latest one, for minutes already closed for more than 30 s. Later runs corrected 4–10 of those rows per version, adding 5–225 trades. An independent count from silver gave the same numbers, and every added trade had reached the broker more than 30 s late. These are the trades the stream's window rule drops.

**QS1: yes, Metabase serves the lake directly.**
- Queries take about 0.1 s warm, next to live ingest. The first ones after a restart take 1–4 s, because each connection attaches the lake.
- `DELETE`, `DROP` and `CREATE` from Metabase are refused (`READ_ONLY`).
- After deleting Metabase's volume, `make dashboard` rebuilt everything.

| Measure | Result |
|---|---|
| `make gold` at 0.13–0.28M trades | 0.1–0.6 s |
| `make gold` at 1.0–2.3M trades, in the 30 s loop | median about 0.6 s; worst 4.8 s with the laptop busy |
| `make gold` as a fresh process at 2.3M trades | 1.2–2.5 s, plus start-up |
| Age of the newest trade in gold, 30 s loop, 500 trades/s | 2–7 s just after a refresh, at most 37 s just before the next |

Full recompute (D1) is far from its limit at this size. Revisit incremental refresh when a run takes a large part of the 30 s interval.

**The two freshness labels earn their place (D5).** With ingest stopped and trades still being produced, the dashboard showed "refreshed 31 s ago" next to "data through 3 min ago". `refreshed_at` alone would have looked healthy.

**Surprises**
- **Ingest broke gold.** Every 60 batches, ingest flushed inlined rows for the whole lake, gold included. When that landed during a gold refresh, the gold commit failed and the loop crashed. Fix: ingest flushes only its own tables, and the gold loop keeps the old gold and retries after a conflict. The lesson: sharing a lake is fine, but each table needs one owner for maintenance too. `make compact` still works on the whole lake and can cause the same conflict, which the loop now survives.
- **A shared DuckDB file made Metabase hang.** Its pooled connections all opened one file and set up the same login and attachment at once. First they conflicted, then the pool got stuck and queries timed out. With one in-memory DuckDB per connection, 448 of 448 test queries passed, at 4 and 12 in parallel, right after restarts. This goes against the driver guide's advice, which is about data stored in the file; here everything lives in the lake.
- **Text labels need `scalar.field`** in this Metabase version, or the card shows an error icon.

**Open: alerts miss p95 < 5 s when everything runs on one laptop** (500 trades/s, trade arrival to alert arrival):

| Running | `fat_finger` p95 | `account_burst` p95 |
|---|---|---|
| Detector and producer only | 2.1 s | 5.2 s |
| Plus ingest, gold loop and Metabase | 5.9 s | 17.2 s |

The rules are the same in both runs, so the difference is contention, not design. ADR-001 keeps the two paths separate in code, but on one laptop they still share CPU and memory. `account_burst` is also slightly over the target on its own, where Phase 3 measured it under.

**Known issue:** when a commit fails in `lake_ingest/land_batch.py`, the rollback that follows hides the original error (fixed in gold, not there).

## Planned spike
DuckDB batch job recomputing exact aggregates; reconciliation query; replay-based backtest of one rule.

## Exit criteria
- [ ] ADR-007 written
- [ ] Precision/recall reported per anomaly type
