# ADR-012: Alert baselines — computed in batch, published to the stream

Status: Accepted (condition: the [load test](../design/production-design.md#4-what-each-environment-can-prove) must pass before production)    Date: 2026-12-31    Owner: Kids

**Spike status (2026-12-31):** the rule raises the right alerts on a live stream and loses none in a crash. With shares learned from silver, 109 of 110 alerts were real and all 78 bursts were caught, on simulated trades. Replaying that run gave the same alerts, none new and none missing. With the lake down for 5 minutes, and the detector killed during that time, no alert was lost. All four local checks pass; the load test is still to come. The rule is the detector's default since 2026-12-31, as rule version 4. See the [results](../design/phase-4-batch-serving-reconciliation.md#spike-alert-baselines-m5).

## Decision

**The batch side computes what is "normal" and publishes it to a Kafka topic, `fx.baselines`. The detector keeps the latest version in memory and never reads the lake.**

- **Slow facts come from silver, fast facts from the stream.** A user's usual share of all trades changes slowly. How busy the market is right now changes in seconds.
- **`account_burst` compares the user with the market at that moment:**

  ```
  expected  = user's usual share × all trades in this window so far
  alert if    trades by the user ≥ max(50, expected + 5 × √expected)
  ```

- **Baselines are versioned.** Each version has an `effective_from`, set a little in the future so it arrives before it applies. A window uses the version valid at its `window_start`, live and in a replay.
- **No usable baseline means the flat limit of 50,** the rule before this one. Noisy, but never silent.

## 1. Driving requirement

- **Alerts must be worth reading.** With the flat limit, 94% of `account_burst` alerts are false (Phase 3: 58 of 991 correct), because the busiest users cross a flat limit in every window.
- Alerts at p95 < 5 s (C4), so the detector can't scan history.
- **Alerts must not stop when the lake does** (C16). The lake is built for analysts: maintenance or a slow query there must not delay an alert.
- Replay for backtests (C8).
- Small operations team (C3): no new system if an existing one will do.

## 2. Alternatives considered

Precision and recall come from an [offline test](../design/research-real-time-alerts.md#2-test-on-our-own-trades) on simulated trades, not from the live stack.

**What to compare with**

| | Precision | Recall | Verdict |
|---|---|---|---|
| Flat limit (before) | 0.03 | 1.00 | Whales alert in every window |
| The user's own median | 0.10 | 1.00 | When a pair gets busy, every heavy user looks abnormal |
| The user's own median, muted while a pair is busy | 0.79 | 0.86 | Misses real bursts, against ADR-006 (a miss costs more than a duplicate) |
| **Usual share × market activity** ✅ | 0.99 | 1.00 | Expect less with real users; see "What I gave up" |

**Where the usual share lives**

| | Detector queries silver | State in the stream | **Published to Kafka** ✅ |
|---|---|---|---|
| Lake down | Alerts stop | Not affected | Alerts continue on the last version |
| Long history, median | Easy SQL | Large custom state | Easy SQL |
| Learns a burst as normal | Unlikely with a median | Likely with a short memory | Unlikely with a median |
| Reacts to a changed habit | At the next read | Within minutes | At the next version |
| Replay | Only with time travel | Depends on where the replay starts | Same version for the same window |
| New parts | None | None | One small job, one topic |

Razorpay's detector reads its analytics database directly. That suits a highly available ClickHouse, not a lake built for analysts.

**How to publish:** one message holds one whole version, so the detector switches all at once or not at all. The topic uses time retention, longer than `fx.trades`. Compaction would delete the old versions a replay needs.

## 3. Deciding axis

**Independence at run time vs freshness of "normal".** Independence matters more: an hour-old baseline makes some alerts worse, but a dead lake would stop all of them. Coupling is not removed, only made smaller. A wrong baseline still causes wrong alerts, so the job checks each version before publishing it, like gold does.

## 4. What I gave up

- **Old baselines cause false alerts.** One user who suddenly becomes busy raised about 6 a minute in the test, until the next version. The notifier's 60 s cooldown would cut that to about 1.
- **Exact replays for this rule.** Trades push the limit up as well as the count, so an alert can fire mid-window and no longer hold at the end. In the test 2 of 550 live alerts were missing from a one-batch replay, and the replay never added one. Accepted on 2026-12-30 as an exception to ADR-006, up to 1% missing.
- **Very busy users are harder to catch.** A burst must stand out from their normal traffic. The test had only 3 such bursts, too few to measure.
- **Realism.** The simulator spreads a pair burst over users exactly by their usual share. Real users don't, so 0.99 is a best case.
- One more job and one more contract to operate.
- **A long lake outage weakens the rule.** No new versions arrive, and the topic's retention deletes the old ones. A detector restarted after that has only the flat limit. Baseline age needs an alarm well before then.

## 5. What would change my mind

- **The rule misses p95 < 5 s in the load test.** Then: a simpler rule, or Flink, which reopens ADR-005.
- **Habits change faster than the refresh.** Then: refresh more often, and after that a share kept in the stream.
- **Users trade by hour or weekday.** Then one share per hour of the week. The simulator has no such pattern.
- **More than about 10,000 users with a baseline.** One message gets too big. Then: one record per user plus a "version complete" marker.
- **Alerts start blocking trades automatically.** Then a noisy fallback is no longer safe.
