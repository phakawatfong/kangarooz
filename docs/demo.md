# Demo: one trade, two paths (about 2 minutes)

Shows the core decision (ADR-001): alerts are fast, reports are exact.

## Before the audience arrives

Needs Docker, uv, Java 17 (`sdk env`) and the keys in `.env` (see the README).

```bash
make setup        # first time only
make up
make register
make dashboard    # prints the dashboard link and which login to use
```

Then start these, each in its own terminal, and wait until the first two print batches:

```bash
make stream       # trades -> bronze + silver
make detect       # trades -> alerts
make baselines ARGS="--every-sec 300"   # users' usual share of trades -> fx.baselines
```

If `make stream` or `make detect` says offsets are missing, the last run is older than Kafka's 24 h retention. `make reset` starts clean, but **deletes all local lake and Kafka data**; run `make up`, `make register` and `make dashboard` again after it.

## The demo

| Time | Do | Say |
|---|---|---|
| 0:00 | `make produce ARGS="--duration 180 --fat-finger-per-min 6"` | Synthetic trades, with labelled anomalies, late trades and duplicates mixed in |
| 0:15 | `make console`, open topic `fx.alerts` | The fast path. A trade 20 times the usual size raises an alert in seconds. It can't wait for late data |
| 0:45 | `make gold ARGS="--every-sec 30"` | The exact path. Every run recomputes from silver and publishes only if gold matches silver |
| 1:00 | Open the dashboard link, pick a pair | DuckDB runs inside Metabase and reads the lake directly. No copy of the data |
| 1:20 | Point at the last few minutes as they change | Trades more than 30 s late are missed by the stream's window rule, and corrected here on the next run |
| 1:40 | Stop `make stream` (Ctrl+C), keep gold running, wait a minute | "Refreshed at" still looks fresh, "data through" falls behind. One label alone would hide a dead pipeline |

## Good to know

- The demo shows that the logic is right, not how fast it is. How production is sized and tested: [production design](design/production-design.md).
- `account_burst` alerts are worth showing only once `make baselines` has published a version, which needs about 8 minutes of trades. Until then a flat limit applies and most of them are false ([ADR-012](adr/ADR-012-alert-baselines.md)). Run `make produce ARGS="--duration 600"` beforehand, or show `fat_finger`.
- Spikes in volume are the injected anomalies. Gold is exact, not cleaned.
