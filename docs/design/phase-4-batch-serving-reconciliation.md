# Phase 4 — Batch Layer, Serving & Reconciliation (Week 4)

**Status:** thin slice done (M3–M4) · alert baselines next (M5, [plan below](#spike-alert-baselines-m5)) · the rest waits · **DDIA:** Ch 10, 12

## Goal
Build the Lambda analytics path and grade the detector against ground truth.

## Questions to answer
- Serving by use case (ADR-001): reports read batch, freshness dashboards read speed. How to label freshness, and how big the speed-vs-batch gap gets.
- Fired alerts vs batch labels vs ground truth — what each one means.
- Precision / recall using the Phase 1 matching rule; how much late data the stream missed.
- Backtesting a rule change by replaying history (Kappa property).
- Moving baselines for the rules deferred from Phase 3 (`price_spike`, `volume_burst`, and per-user `account_burst` to fix the whale false positives): keep them in streaming state, or compute them from silver? The second couples the alert path to the batch path. **Proposed answer:** slow facts from silver, published through Kafka; fast facts from the stream ([ADR-012](../adr/ADR-012-alert-baselines.md), [research](research-real-time-alerts.md)). `volume_burst` is also the hot-key example for ADR-008 (EUR/USD carries most trades).

## Open questions (design review, 2026-10-17)
- Batch model and serving views read **silver** (deduplicated), never bronze.
- Reconciliation measures the speed-vs-batch gap, i.e. how much late data the stream missed. What threshold would trigger widening the watermark?

## Decisions (ADRs)
- ADR-007 Lambda drift + reconciliation design (+ batch scheduler: cron vs Dagster vs Airflow). Not written. Until then the gold and baseline jobs run on simple timers: they don't depend on each other
- [ADR-012](../adr/ADR-012-alert-baselines.md) Alert baselines: computed in batch, published to the stream — Proposed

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

## Spike: alert baselines (M5)

**Status:** QA1 failed on latency (2026-12-30), stopped for a decision; QA2–QA4 not started · tests [ADR-012](../adr/ADR-012-alert-baselines.md)

**Purpose:** find out whether `account_burst` can compare a user with the whole market, on the real stack, without making alerts depend on the lake. Riskiest question first. **Stop when the checks pass.**

**Pipeline**

```
fx.trades ──► detector: count per user + count for the whole market ──► fx.alerts
                 ▲ latest baseline versions, in memory
silver ──► baseline job (timer) ──► fx.baselines
```

### QA1. Can Spark compare a user with the market inside 5 s?
Do this first, with a hand-made baseline and no batch job. If it fails, the rest is pointless.
- **Build:** each trade counts twice, once for its user and once for the whole market, in the same `groupBy(window, key)`. `foreachBatch` then joins the users that changed with the market's row and the baseline, and writes the alerts to Kafka. No custom state. The join misses nothing: a user's count only rises when the user trades, and more market activity only raises the limit.
- **Measure:** today's rule and the new one in the same session, detector and producer only. Phase 4 measured today's rule at 5.2 s p95 and Phase 3 at 1.3–1.7 s, so today's number is needed first.
- **Check:**
  - [ ] **Failed, see results below:** p95 < 5 s for `account_burst`, and no more than 1 s slower than today's rule in the same session
  - **If it fails: stop, record it, and bring the options back** (custom state, a simpler rule, Flink)

#### QA1 results (2026-12-30): failed on latency, the rule itself works

**Setup:** detector and producer only, 500 trades/s, 5 min per run, the two rules taking turns, 6 injected account bursts/min. The shares were hand-made from the simulator's own weights, so precision here is a best case.

| Run | Rule | `account_burst` p95 | Real alerts | Bursts found |
|---|---|---|---|---|
| 1 | Flat 50 (today) | 4.5 s | 41 of 542 | 28 of 29 |
| 2 | Share × market | **6.2 s** | 38 of 39 | 26 of 26 |
| 3 | Flat 50 (today) | 5.8 s | 55 of 528 | 36 of 36 |
| 4 | Share × market | **7.3 s** | 50 of 50 | 32 of 32 |

- **Both limits are missed:** p95 is over 5 s, and 1.5–1.7 s slower than today's rule. Each new-rule p95 rests on only 39–50 alerts, so treat it as approximate.
- **Today's rule has no margin either:** 4.5–5.8 s.
- **The first version counted twice.** It joined the micro-batch with itself, and Spark ran the streaming aggregation twice in spite of `persist()` (12 state stores instead of 6; p95 7.1 and 7.4 s). Reading the counts once, with a window function, fixed that.
- **Most of a batch is fixed cost, not counting.** A batch of about 1,300 trades takes 2.4 s: about 0.7 s for Spark's progress files, and most of the rest inside the step that saves state. An alert waits for the running batch and then its own, so batch time counts almost twice.
- **Fewer partitions help.** With 2 instead of 6, a batch took 1.8 s instead of 2.4 s (one short run, alert latency not measured).
- **The laptop was not in a fair state:** on battery in Low Power Mode, with the company's security scanner using about 2.5 of 8 cores while Spark's Java process used under half of one. Scanning the many small state files is the likely reason batches are slow, but that is not proven. Phase 3 measured 0.3–0.7 s per batch with the same rule, and its power state wasn't recorded.

**Next, to be decided:** repeat with both rules on 2 partitions, on mains power with Low Power Mode off. Until then this doesn't show that Spark can't do it, or that it can.

### QA2. Are the alerts worth reading?
- **Build:** `services/baseline_builder/` with its SQL in `sql/`: silver → each user's median share of trades per 10 s window. It checks the result, then publishes one versioned message to `fx.baselines` (new Avro schema). `make baselines`, with `--every-sec` like `make gold`. Alerts fill the existing `baseline` field with the expected count.
- **Check** (`make grade`, live, at least 30 min and 30 injected bursts):
  - [ ] Precision ≥ 0.80 and recall ≥ 0.95. The offline test gave 0.99 and 1.00, so a much lower result needs an explanation

### QA3. Does a replay still give the same alerts?
- **Check,** replaying a run in which the baseline changed at least once:
  - [ ] The replay adds no new `alert_id`
  - [ ] At most 1% of live ids are missing from the replay (offline: 2 of 550)

### QA4. Do alerts survive without the lake?
- **Check:**
  - [ ] Postgres and Garage stopped for 5 minutes: alerts keep arriving, on the last version
  - [ ] Detector restarted while the lake is down: it reloads the baseline from Kafka
  - [ ] Empty `fx.baselines`: the rule falls back to the flat limit and says so in the log

### Starting values (tune only if a check fails)

| Setting | Value | Why |
|---|---|---|
| Limit | `max(50, expected + 5 × √expected)` | As tested offline |
| History | Last 60 min of silver, skipping the newest 2 min | Short, so a demo can use it. The test learned from 30 min. The newest windows are still filling |
| Refresh | Hourly; every 5 min in tests and the demo | Hourly is Uber Argos's interval |
| `effective_from` | Publish time + 1 min | The version must arrive before the first window that uses it |
| `fx.baselines` retention | 48 h, not compacted | Longer than the 24 h of `fx.trades`, so a replay finds its versions |

### Deliberately not built
`volume_burst`, `price_spike`, the notifier, per-hour baselines, a scheduler, a feature store. `volume_burst` can reuse the same topic later. `price_spike` can't: a price from minutes ago is already wrong, so its baseline belongs in the stream.

## Later spike
Reconciliation query; replay-based backtest of one rule. (The exact batch recompute is done, see M3.)

## Exit criteria
- [ ] ADR-007 written
- [ ] ADR-012 accepted or rejected, from the M5 results
- [ ] Precision/recall reported per anomaly type (done for `fat_finger` and `account_burst` in Phase 3; the other two rules aren't built)
