# Production design: why each function exists

**Status:** accepted · **Date:** 2026-12-30

**The rule for this project:** a function exists because a production requirement needs it. The local stack shows that the
logic is correct. It is never a benchmark, and "it fits on one machine" is never a reason for a decision.

## 1. Why each function exists

| Function | Production requirement | Without it | Production shape | In this repo |
|---|---|---|---|---|
| **Durable event log** (`fx.trades`) | No acknowledged trade is lost. Many readers, each at its own speed. Replay | One slow reader delays the others, and a bug can't be fixed by reprocessing | Kafka-protocol cluster: 3 brokers in 3 zones, 3 copies, a write needs 2 of them, 7 days kept | One broker, one copy |
| **Schema registry** | Teams change messages without breaking each other | One bad deploy stops every consumer | Highly available registry; compatibility checked in CI before release | Built, compatibility enforced |
| **Outbox at the source** | The trade database and the log must agree | Alerts for trades that were rolled back, or trades nobody sees | Transactional outbox or CDC in the trade service | Design only; the simulator writes straight to the log |
| **Alert detector** | An alert is useful only while someone can still act: p95 < 5 s | Fraud and typos surface in tomorrow's report | Supervised stream job with checkpoints on durable storage. A standby copy if restart time breaks the target | Two rules built |
| **Alert baselines** ([ADR-012](../adr/ADR-012-alert-baselines.md)) | People must trust alerts | Over 90% are false, so people stop reading them | Batch job publishes versioned baselines. Alerts never wait for the lake | Built, and the default rule. The job is started by hand |
| **Notifier** ([ADR-006](../adr/ADR-006-delivery-guarantee.md)) | An alert must reach a person, once if possible | **Alerts sit in a topic nobody watches** | Sends, records `alert_id`, applies a cooldown. Its store survives restarts | **Not built** |
| **Lake ingest** | Every trade lands exactly once, late ones included | Reports double-count or miss money | Bronze, silver and ledger commit together | Built, crash-tested |
| **Bronze** | Audit, and rebuilding after a bug, beyond the log's 7 days | A bug older than 7 days can't be repaired | Append-only, with a retention lock where regulation asks for it | Built, no retention rule |
| **Silver** | One trusted, deduplicated version of each trade | Every analyst deduplicates differently | Partitioned by trade day; dedupe limited to the days a batch touches | Built; dedupe scans all of silver |
| **Gold** | Reports are exact and < 60 s fresh | Every dashboard recomputes from raw trades, slowly and differently | Recompute **only the minutes that changed**; publish only if they match silver | Built as a full recompute |
| **Dashboard** | Analysts see the numbers and how fresh they are | A dead pipeline looks healthy | Read-only access, own credentials, two freshness labels | Built; admins can see lake credentials |
| **Compaction** | Query cost stays flat as data grows | Tens of thousands of small files a day | Scheduled, with an alert when it falls behind | Built, run by hand |
| **Grader** | A rule change must be shown to be better before release | Thresholds are changed on opinion | Replay with a new `rule_version` into a separate topic, compared with labelled cases | Built on simulated labels |
| **Observability** | Someone knows it broke before customers do | A stuck job passes an "is it running" check | Alerts on consumer lag, time since last batch, data age, baseline age | Not built |

## 2. Size it from the requirements

From the production target, about 130 bytes per trade in the log and about 50 bytes per trade in each Parquet table. Those two
are properties of the data, not of a computer.

| | 1,000 trades/s | 5,000 trades/s |
|---|---|---|
| Trades per day | 86 M | 432 M |
| Log, 7 days × 3 copies | ~240 GB | ~1.2 TB |
| Bronze + silver per month | ~260 GB | ~1.3 TB |
| Rows per 5 s ingest batch | 5,000 | 25,000 (100,000 in a 20k/s burst) |

**What this decides**
- **Network and broker throughput are not the problem:** a 20k/s burst is about 2.6 MB/s. Copies are for safety, not speed.
- **Anything that reads all history on every run fails.** Two parts do: gold's full recompute and silver's dedupe. Both must become limited to the days or minutes a batch touches.
- **Retention is a design decision, not a clean-up job:** over 1 TB a month.

## 3. Alert latency budget (p95 < 5 s)

A design allocation, not a measurement. Each part gets a limit, so a load test can show which one breaks.

| Step | Budget |
|---|---|
| Trade in the log → picked up by the detector (waiting for the running batch) | 1.5 s |
| Rule evaluated and state saved | 1.5 s |
| Alert written to `fx.alerts` | 0.5 s |
| Spare, for bursts | 1.5 s |

The notifier's own delivery time comes on top and needs its own target.

## 4. What each environment can prove

| Question | Local stack | Production-like environment |
|---|---|---|
| Is every trade counted once, also after a crash? | ✅ | ✅ |
| Does a replay give the same alerts? | ✅ | ✅ |
| Which rule gives fewer false alerts? | ✅ on simulated trades | Real labelled cases needed |
| Is p95 under 5 s? Can it take 20k/s? | ❌ never | ✅ load test |
| How long is recovery? What does it cost? | ❌ never | ✅ |

**Load test to pass before release:** 5,000 trades/s for one hour with a 20,000/s burst, on the production topology, with ingest,
gold and dashboards running. Alerts p95 < 5 s, gold < 60 s old, no lost trades, and the detector killed once during the burst.

## 5. Gaps, most important first

1. **Notifier:** without it no alert reaches anyone.
2. **Baselines run on a schedule, with an alarm on their age:** without fresh ones the notifier would mostly send false alerts. `fat_finger` has no baseline yet, and about 90% of its alerts are false on simulated trades; real trade sizes are needed to set its limit.
3. **Gold and silver dedupe limited to what changed:** today's versions don't survive production volume.
4. **Observability:** lag, progress, data age.
5. **Single points of failure:** detector, ingest, lake catalog database. Ingest stops when the lake is unreachable, and nothing restarts it.
6. **Access:** separate read-only credentials for the dashboard; no passwords in error messages (ingest logs the catalog password when the lake is down).
7. **Data residency per region** (C14).

## 6. Decisions that leaned on "one laptop"

Without that reason, do they still hold? Confirmed by the owner on 2026-12-30.

| Decision | Does it hold? | Production reason, or what is open |
|---|---|---|
| [ADR-002](../adr/ADR-002-broker-and-schema.md) Redpanda | **Yes, as "a Kafka-protocol log"** | Every service depends on the protocol, not the product. Redpanda, Kafka or a managed service is an operations and licence choice |
| [ADR-003](../adr/ADR-003-table-format.md) DuckLake | **Yes, with a condition** | Bronze, silver and ledger in one commit is a production reason. The condition: only DuckDB reads it. A second engine means Iceberg |
| [ADR-004](../adr/ADR-004-object-storage.md) Garage | **For development only** | Production needs replicated, managed object storage. The decision that matters is the S3 API |
| [ADR-005](../adr/ADR-005-stream-engine.md) Spark | **Yes, but not in local mode** | A 5 s target allows micro-batches. Production runs it supervised, on more than one machine. The load test decides |
| Gold D1, full recompute | **No** | Reads all history on every run. Must become incremental |
