# Research: how real systems design real-time detection, and what fits us

**Status:** done, feeds [ADR-012](../adr/ADR-012-alert-baselines.md) (Accepted) · **Date:** 2026-12-26, replay test added 2026-12-30

**Question:** 94% of our `account_burst` alerts are false (Phase 3). How do production systems decide what is
"normal" in real time, and which of their choices fit our requirements?

## 1. What production systems do

| System | Problem and scale | Where "normal" comes from | How the live path gets it |
|---|---|---|---|
| [Razorpay ADA](https://aws.amazon.com/blogs/big-data/how-razorpay-built-real-time-anomaly-detection-with-amazon-msk/) (2026), payments. **Closest to us** | 5B events/day, alerts in < 30 s | Baselines computed ahead of time in ClickHouse, aware of weekday and hour | Flink looks them up without blocking; rules arrive through a Kafka topic |
| [Uber Argos](https://www.uber.com/blog/argos-real-time-alerts/) (2015), outages | Tens of millions of metrics | Median of about 730 chosen history points, so old outages don't distort it | Thresholds calculated ahead of time, updated hourly |
| [Uber Michelangelo](https://www.uber.com/en-US/blog/michelangelo-machine-learning-platform/) (2017), ML features, e.g. restaurant prep time | 250k predictions/s | Slow features in daily batch (7-day average); fast ones in the stream (1-hour average) | Both are copied to Cassandra; models never query the data lake |
| [Databricks feature views](https://www.databricks.com/blog/real-time-fraud-detection-feature-views) (2026), card fraud. Vendor example | Not stated | 30-day batch history plus recent streaming activity | Merged on read; the payment is scored on request |
| [Flink fraud demo](https://flink.apache.org/2020/03/24/advanced-flink-application-patterns-vol.2-dynamic-updates-of-application-logic) (2020) | Demo | Fixed limits in each rule | Rules broadcast to the running job through Kafka |
| [Uber sessions](https://www.uber.com/en-US/blog/kappa-architecture-data-stream-processing/) (2020), replay | 10 TB per backfill | Not applicable | One streaming job; a backfill swaps the Kafka source for the Hive table |

**What they share**
1. **Static thresholds stop working** once normal differs per customer. Razorpay reports over 90% fewer false positives after replacing them.
2. **Slow facts are computed in batch, fast facts in the stream.** The live path reads a small, ready-made result. It never scans history.
3. **Duplicates are handled by identity.** Razorpay's key is `tenant:rule:version:entity:window_start`, the same idea as our `alert_id`.
4. **Rules are data with a version**, so they change without a redeploy.

**Where they differ:** Razorpay's detector does read baselines from its analytics database while running. That works with a
highly available ClickHouse. Our lake is built for analysts and may be down for maintenance, so the same choice would make alerts
only as reliable as the lake.

**Regulation:** for firms doing algorithmic trading, [RTS 6 Article 16(5)](https://www.legislation.gov.uk/eur/2017/589/article/16)
says real-time alerts "shall be generated within five seconds after the relevant event". Our 5 s target is therefore
realistic, but softer: ours is a p95 measured from the broker, not from the event. (UK text, marked for future revocation.)

## 2. Test on our own trades

**Method:** the simulator on a virtual clock, without Kafka or Spark. 6 seeds; for each, 30 min to learn "normal" and 30 min
to score, at 500 trades/s and 2 injected account bursts/min. Same late-trade rule and matching as `make grade`.

| Rule (never below 50 trades per 10 s) | Precision | Recall | False alerts/min |
|---|---|---|---|
| A. Flat 50 (today) | 0.03 | 1.00 | 98.5 |
| B. User's own median | 0.10 | 1.00 | 28.0 |
| C. B, muted while a currency pair is busy | 0.79 | 0.86 | 0.6 |
| **D. User's usual share × current market activity** | **0.99** | **1.00** | **0.03** |
| D, checked every second while the window fills | 0.99 | 1.00 | 0.03 |
| D, after two users swapped habits and before a refresh | 0.33 | 1.00 | 6.0 |

B, C and D alert above `expected + 5 × sqrt(expected)`.

- **A per-user baseline alone is not enough.** Almost all of B's false alerts (5,032 of 5,036) happen during volume bursts:
  when a pair gets busy, every heavy user gets busier too.
- **D compares the user with the market at that moment.** Share is slow (batch); market activity is fast (stream).
- **Muting (C) loses real bursts,** 14% of them.
- **Old baselines have a visible cost:** one user who becomes busy causes about 6 false alerts/min, one per window, until the next refresh.

- **Replays are no longer exact.** The limit rises with market activity, so an alert can fire mid-window and not hold at the end. Fed in arrival order in batches of 0.5–5 s, the live rule gave up to 2 alerts (of 550) that a one-batch replay didn't. The replay never added one.

**Limits**
- D looks nearly perfect partly because the simulator spreads pair bursts across users exactly by their usual share. Real users react unevenly, so expect worse.
- The simulator has no daily or weekly pattern.
- Only 3 of the 362 bursts hit an already-busy user, so recall for those users is not really tested.
- This tests the rule, not Spark latency. A share kept in the stream was not tested.

## 3. What fits us

| Requirement | Appropriate choice | Seen elsewhere, not for us now |
|---|---|---|
| Alerts p95 < 5 s | Keep Spark micro-batches; the detector uses a baseline held in memory | Flink: nothing here needs lower latency yet |
| Alerts keep working when the lake is down | Baseline job **publishes** to `fx.baselines`; the detector never queries the lake | Live lookup in the analytics database (Razorpay) |
| Small team (C3): few systems to run | Reuse the event log | A feature store or key-value store, until many services need the same baselines |
| Replay gives (almost) the same alerts (C8) | Each baseline has a version and start time; a window uses the one valid at `window_start`. Keep versions as long as trades: a [compacted topic](https://docs.confluent.io/kafka/design/log_compaction.html) would delete old ones | Always using the latest value |
| A bad baseline must not break alerts | Check before publishing; use the median; keep the last good one; alert on its age | |
| Few, explainable alerts | `baseline` and `threshold` are already in the alert contract; cooldown in the notifier | ML models: out of scope, and hard to explain |
| Replay older than Kafka retention | Later: same detector, reading bronze instead of Kafka (Uber's approach) | Copying history back into Kafka, which Uber rejected |

```
fast:  fx.trades ──────────────► detector (counts per user and market) ──► fx.alerts
            │                        ▲ usual share per user, held in memory
            ▼                        │
slow:  bronze + silver ──► baseline job ──► fx.baselines
              └──────────► gold ──► Metabase
```

**Schedule**

| Job | Trigger | Why |
|---|---|---|
| Bronze + silver | Every 5 s, one transaction (unchanged) | Silver is a light clean-up, and one transaction gives exactly-once |
| Gold | Every 30 s (unchanged) | Reports must be < 60 s fresh |
| Baselines | Hourly; every few minutes in a demo | Habits change slowly. Hourly is Argos's interval, to be tuned |
| Alerts | Continuous | Must not wait for any of the above |

The baseline job and gold both read silver but don't depend on each other, so a simple timer is enough. Dagster or Airflow
earns its place when jobs depend on each other, need backfills, or have more than one operator (ADR-007).

**The other rules**

| Rule | "Normal" | Source |
|---|---|---|
| `volume_burst` | Usual trades per pair | Published baseline |
| `price_spike` | Market price in the last few seconds | Stream: a price from minutes ago is already wrong |
| `fat_finger` | Usual amount per pair | Published baseline, but the simulator uses one size for every pair, so there is nothing to gain yet |

## 4. Open risks to settle in a spike

1. **Can Spark do D on unfinished windows?** *Settled in QA1: yes, and correctly.* It needs a per-user count and a market total for the same unfinished window. The spike tries
   counting each trade under two keys and joining them in `foreachBatch`.
2. **Latency is unproven.** Only a [load test](production-design.md#4-what-each-environment-can-prove) at the production rate can show p95 < 5 s.
3. **One message per baseline version** makes a switch all-or-nothing and is small for 1,000 users. It won't scale to
   millions of users, which would need one record per user plus a "version complete" marker.

The spike plan and its pass/fail checks are in [phase 4, M5](phase-4-batch-serving-reconciliation.md#spike-alert-baselines-m5).

## Sources and how they were read

Razorpay, RTS 6, Argos, Michelangelo, Databricks, both Uber posts and the Flink post were read in full. They are company or
vendor accounts, so their results are self-reported. No exchange or regulator publishes its internal surveillance design in
the sources found.
