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
- [ADR-012](../adr/ADR-012-alert-baselines.md) Alert baselines: computed in batch, published to the stream — Accepted

## Thin slice (walking skeleton, M3–M4)

Finishes the walking skeleton: one thin example of the batch path and the serving path. Everything else in this phase waits.

**Questions this slice answers**
- **QB1. Is the batch path exact?** Gold recomputed from silver must include trades that arrived after the stream's 30 s watermark (the simulator's 40–120 s late group). This is the reason the Lambda path exists (ADR-001).
- **QS1. Can a BI tool serve the lake?** Metabase reading DuckLake as a separate DuckDB client, alongside the Spark writer (DuckLake's catalog allows several clients).

**Decisions (2026-12-26, before the build)**

| # | Decision | Why | Rejected |
|---|---|---|---|
| D1 | Full recompute: delete + insert in one DuckLake transaction. **Slice only, not the production design:** it reads all history on every run ([gap 3](production-design.md#5-gaps-most-important-first)) | A rerun gives the same state. Readers see the old gold or the new gold, never half | Incremental: must track which minutes late trades touched |
| D2 | Check before commit: gold is compared with silver in the same transaction, and a mismatch rolls back | Ingest keeps writing silver, so a later check would compare two different snapshots and fail falsely. Bad gold is never published | A separate check after the commit |
| D3 | Store `quote_volume` (Σ rate × base_amount) as well as `vwap` | A VWAP can't be averaged. An hourly VWAP is Σ quote_volume / Σ volume | `vwap` only: roll-ups in the BI tool would be silently wrong |
| D4 | Open and close are ordered by `event_timestamp`, then `trade_id` | Timestamps are in ms, so ties happen, and a rerun could pick a different trade | Timestamp only |
| D5 | Two freshness labels: `refreshed_at` (the job ran) and "data through" (the latest minute in gold) | If ingest dies while gold keeps running, `refreshed_at` still looks fresh | `refreshed_at` only |
| D6 | Metabase with the DuckDB driver, lake attached `READ_ONLY` | DuckDB stays the OLAP engine. The driver documents DuckLake with a Postgres catalog, and an image exists for our DuckDB version | Superset: no documented DuckLake setup. Rill: native DuckLake, but a custom S3 endpoint is undocumented. Copying gold to Postgres: an OLTP engine doing OLAP work, plus a copy that can drift |
| D7 | The dashboard is created by a script | `make reset` wipes Metabase's own database, and the demo must be rebuildable | Building it by hand |

**Known limits of this slice:** the current minute is partial; injected anomalies stay in gold (exact, not cleaned), so highs, lows and volumes spike; volume is in base currency, so never sum it across pairs; Metabase admins can read the lake credentials (Phase 6 security).

**M3. Gold batch — `make gold`**
- One DuckDB SQL job: `silver_fx_trade` → `gold_pair_minute`, per `currency_pair` per minute of `event_timestamp` (UTC): open, high, low, close (by event time), VWAP = quote_volume / volume, volume = Σ(base_amount), quote_volume = Σ(rate × base_amount), trade_count, plus `refreshed_at`. `rate` is widened to `DECIMAL(38,8)` first: two `DECIMAL(18,8)` values overflow when multiplied in DuckDB.
- Simplest refresh: full recompute, enough to prove the numbers are exact. At production volume (up to 432M trades a day) it must recompute only the minutes that changed.
- `make gold ARGS="--every-sec 30"` reruns it in a plain loop. Every 60 s would miss the 60 s freshness target, because the ingest trigger, the lake write and the run itself come on top. No scheduler decision yet (ADR-007).
- **Checks:**
  - [x] Per pair and day, gold volume and trade count equal silver's
  - [x] A trade that arrived after the 30 s watermark appears in gold after the next run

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

Local stack, used to check correctness only. Timings measured on a development machine were removed on 2026-12-30: they say nothing about production ([why](production-design.md#4-what-each-environment-can-prove)). 2.56M trades in silver by the end. Pinned: DuckDB 1.5.6, Metabase 0.65.2 with DuckDB driver 1.5.6.0.

**QB1: yes, the batch path is exact.**
- Every refresh matched silver per pair and day, inside its own transaction, while ingest kept writing.
- DuckLake time travel compared older gold versions with the latest one, for minutes already closed for more than 30 s. Later runs corrected 4–10 of those rows per version, adding 5–225 trades. An independent count from silver gave the same numbers, and every added trade had reached the broker more than 30 s late. These are the trades the stream's window rule drops.

**QS1: yes, Metabase serves the lake directly.**
- Queries work next to live ingest.
- `DELETE`, `DROP` and `CREATE` from Metabase are refused (`READ_ONLY`).
- After deleting Metabase's volume, `make dashboard` rebuilt everything.

**The two freshness labels earn their place (D5).** With ingest stopped and trades still being produced, the dashboard showed "refreshed 31 s ago" next to "data through 3 min ago". `refreshed_at` alone would have looked healthy.

**Surprises**
- **Ingest broke gold.** Every 60 batches, ingest flushed inlined rows for the whole lake, gold included. When that landed during a gold refresh, the gold commit failed and the loop crashed. Fix: ingest flushes only its own tables, and the gold loop keeps the old gold and retries after a conflict. The lesson: sharing a lake is fine, but each table needs one owner for maintenance too. `make compact` still works on the whole lake and can cause the same conflict, which the loop now survives.
- **A shared DuckDB file made Metabase hang.** Its pooled connections all opened one file and set up the same login and attachment at once. First they conflicted, then the pool got stuck and queries timed out. With one in-memory DuckDB per connection, 448 of 448 test queries passed, at 4 and 12 in parallel, right after restarts. This goes against the driver guide's advice, which is about data stored in the file; here everything lives in the lake.
- **Text labels need `scalar.field`** in this Metabase version, or the card shows an error icon.

**Known issue:** when a commit fails in `lake_ingest/land_batch.py`, the rollback that follows hides the original error (fixed in gold, not there).

## Spike: alert baselines (M5)

**Status:** QA1 done: the rule is correct on a live stream (2026-12-30). QA2 done: the alerts are worth reading, on simulated trades (2026-12-30). QA3 done: a replay gives the same alerts (2026-12-31). QA4 done: alerts survive without the lake (2026-12-31) · tests [ADR-012](../adr/ADR-012-alert-baselines.md)

**Purpose:** find out whether `account_burst` can compare a user with the whole market, on the real stack, without making alerts depend on the lake. Riskiest question first. **Stop when the checks pass.**

**Pipeline**

```
fx.trades ──► detector: count per user + count for the whole market ──► fx.alerts
                 ▲ latest baseline versions, in memory
silver ──► baseline job (timer) ──► fx.baselines
```

### QA1. Can the stream compare a user with the whole market?
Done first, with hand-made shares and no batch job.
- **Built:** each trade counts twice, once for its user and once for the whole market, in the same `groupBy(window, key)`. `foreachBatch` compares the users that changed with the market's count and their usual share, and writes the alerts to Kafka. No custom state. Nothing is missed: a user's count only rises when the user trades, and more market activity only raises the limit.
- **Check:**
  - [x] Every alert the rule should raise is raised on a live stream, and no other
  - [x] No alert is lost when the detector is killed

Whether it meets p95 < 5 s is a question for the [load test](production-design.md#4-what-each-environment-can-prove), not for a development machine.

#### QA1 results (2026-12-30): the rule works

| `account_burst`, live runs | Alerts that were real |
|---|---|
| Flat 50 (today) | 376 of 4,829 (8%) |
| Share × market | 345 of 346 (over 99%) |

- **A best case:** the shares came from the simulator's own weights. QA2 tests shares learned from silver.
- **Nothing lost:** in the runs recomputed from the raw trades, the alerts raised were exactly the ones expected. That includes a run in which the detector was killed with `kill -9` three times. The only bursts missed were ones the simulator cut short when it stopped.
- **Design lesson: read a streaming aggregate once.** The first version joined the micro-batch with itself, and Spark ran the whole aggregation twice in spite of `persist()`. A window function over one read avoids it. That doubling would cost just as much in production.
- **Design lesson: the cost is in saving state.** Every shuffle partition saves its state in every micro-batch, so the number of partitions and the checkpoint store belong in the load test. If checkpoints move to object storage, use a checkpoint writer that doesn't need an atomic rename.

### QA2. Are the alerts worth reading?
- **Build:** `services/baseline_builder/` with its SQL in `sql/`: silver → each user's median share of trades per 10 s window. It checks the result, then publishes one versioned message to `fx.baselines` (new Avro schema). `make baselines`, with `--every-sec` like `make gold`. Alerts fill the existing `baseline` field with the expected count.
- **Check** (`make grade`, live, at least 30 min and 30 injected bursts):
  - [x] Precision ≥ 0.80 and recall ≥ 0.95. The offline test gave 0.99 and 1.00, so a much lower result needs an explanation

#### QA2 results (2026-12-30): the alerts are worth reading

One live hour with shares learned from silver, graded for 50 minutes from the first baseline on. A new version was published every 5 minutes, 11 in total.

| `account_burst`, same trades | Alerts that were real | Bursts caught |
|---|---|---|
| Flat 50 (recomputed from the trades) | 110 of 4,849 (2%) | 78 of 78 |
| Learned share × market | 109 of 110 (99%) | 78 of 78 |

- **The one "false" alert is real:** its burst began 5 s before the graded period, so the grader left the burst out.
- **Exact:** recomputing every window from the raw trades, each with the version valid at its start, gives the same 110 alerts.
- **Learning costs nothing here:** the result matches QA1's hand-made shares. Bursts that were in the history did not hide later ones, because the median ignores them.
- **Still a best case:** simulated users never change their habits, and they follow the market exactly.
- **Not shown: bursts by very busy users.** Only 1 of the 78 bursts hit one of the 13 users who normally pass 50 trades per window. It was caught, but one case proves nothing.
- **A user with trades in fewer than half of the windows has a usual share of 0** and gets the flat limit. That covered about 290 of the 1,000 users at the end, and it is the right limit for them.

### QA3. Does a replay still give the same alerts?
- **Check,** replaying a run in which the baseline changed at least once:
  - [x] The replay adds no new `alert_id`
  - [x] At most 1% of live ids are missing from the replay (offline: 2 of 550)

#### QA3 results (2026-12-31): a replay gives the same alerts

The QA2 run, replayed from the oldest trade in Kafka with an empty checkpoint and the same rule version. The replay read all 6.5 million trades as one micro-batch, the opposite extreme from a live run.

| Distinct `alert_id`s | Live | Replay | New | Missing |
|---|---|---|---|---|
| `account_burst`, windows with a baseline | 110 | 110 | 0 | 0 |
| `account_burst`, all windows | 12,812 | 12,812 | 0 | 0 |
| `fat_finger` | 1,622 | 1,622 | 0 | 0 |

- **Each window got its own version.** In 59 of the 110 alerts the user's share differs from the newest version's, and all 59 were judged with the version valid at their window's start. Judging everything with the newest version would lose 11,943 alerts from before the first baseline.
- **The evidence can differ, the id doesn't.** Live writes an alert while the window is still filling, so its `baseline` holds the market count so far. A replay sees the full window, so 64 of the 110 have a slightly higher `baseline`. That fits Phase 3: the notifier acts on the first record per `alert_id`, and the lake keeps the last.
- **Not shown: a near miss.** A replay can lose an alert when the limit rises after live has already fired. That needs a limit above 50, and only 1 of the 110 had one. The offline figure, 2 of 550, remains the better estimate.

### QA4. Do alerts survive without the lake?
- **Check:**
  - [x] Postgres and Garage stopped for 5 minutes: alerts keep arriving, on the last version
  - [x] Detector restarted while the lake is down: it reloads the baseline from Kafka
  - [x] Empty `fx.baselines`: the rule falls back to the flat limit and says so in the log

#### QA4 results (2026-12-31): alerts survive without the lake

Trades kept flowing for 26 minutes, with ingest and the baseline job running next to the detector. The lake was down for 5 of them. The detector was killed with `kill -9` 90 seconds into the outage and restarted at once.

| Windows and trades | `account_burst` expected / raised | `fat_finger` expected / raised | Missing |
|---|---|---|---|
| Before the outage | 45 / 45 | 99 / 99 | 0 |
| **During the outage** | 21 / 22 | 49 / 49 | 0 |
| After it | 50 / 50 | 91 / 91 | 0 |

"Expected" is recomputed from the raw trades of each full window.

- **Alerts never stopped:** new ones reached Kafka in every minute of the outage. The restarted detector read all 14 baseline versions from Kafka.
- **The one extra alert is the known exception.** A busy user was over the limit early in the window (70 trades, limit 66). A market-wide surge then raised the limit to 217, above their final 180. A replay would not repeat this alert.
- **The baseline job recovered by itself.** It published nothing while the lake was down, and a new version on its first run after that.
- **Ingest did not.** It stopped with an error and had to be started again. It then caught up, and every trade was in bronze exactly once. Production needs a supervisor that restarts it.
- **Ingest wrote the catalog password to its log** when the connection failed. This is the "no passwords in error messages" [gap](production-design.md#5-gaps-most-important-first), now seen in practice. Fixed afterwards in `connections/lake.py`.
- **Empty topic:** all 19,913 alerts matched the flat limit of 50, and the log says "none published yet, using the flat limit". Alerts continue, but most are false.
- **Not shown:** a Kafka outage, which stops alerts by design, and a long lake outage. After 48 h without a new version (locally), the topic is empty and a restarted detector falls back to the flat limit.

### Starting values (tune only if a check fails)

| Setting | Value | Why |
|---|---|---|
| Limit | `max(50, expected + 5 × √expected)` | As tested offline |
| History | Last 60 min of silver, skipping the newest 2 min | Short, so a demo can use it. The test learned from 30 min. The newest windows are still filling |
| Refresh | Hourly; every 5 min in tests and the demo | Hourly is Uber Argos's interval |
| `effective_from` | Publish time + 1 min | The version must arrive before the first window that uses it |
| `fx.baselines` retention | 48 h, not compacted | Longer than the 24 h of `fx.trades`, so a replay finds its versions. Production keeps trades for 7 days, so baselines must be kept longer than that |

### Deliberately not built
`volume_burst`, `price_spike`, the notifier, per-hour baselines, a scheduler, a feature store. `volume_burst` can reuse the same topic later. `price_spike` can't: a price from minutes ago is already wrong, so its baseline belongs in the stream.

## Later spike
Reconciliation query; replay-based backtest of one rule. (The exact batch recompute is done, see M3.)

## Exit criteria
- [ ] ADR-007 written
- [x] ADR-012 accepted or rejected, from the M5 results (accepted 2026-12-31)
- [ ] Precision/recall reported per anomaly type (done for `fat_finger` and `account_burst` in Phase 3; the other two rules aren't built)
