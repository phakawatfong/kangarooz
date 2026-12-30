# F1 — Real-time FX Trading Analytics Platform

A self-built, design-first data platform: synthetic FX trades → Redpanda → Spark → anomaly alerts
(Kappa) + DuckLake analytics (Lambda) → Metabase, with OpenTofu for infrastructure.
The point is **architecture judgment**: every component is chosen deliberately and defended in an ADR.

- **Start here:** [why each function exists in production](docs/design/production-design.md)
- Design docs by phase: [`docs/design/`](docs/design/00-overview.md)
- Decisions: [`docs/adr/`](docs/adr/README.md)

## Status

| Phase | Week | Scope | Status |
|---|---|---|---|
| 1 | Wk 1 | Ingestion contract + synthetic producer | ✅ built · ADR-001 + ADR-002 accepted |
| 2 | Wk 2 | Lakehouse storage (DuckLake, Garage, Postgres) | ✅ built · ADR-003 + ADR-004 accepted |
| 3 | Wk 3 | Stream processing + alerts (Spark, Kappa) | ✅ two rules built · ADR-005 + ADR-006 accepted |
| 4 | Wk 4 | Batch layer, serving, reconciliation (Lambda) | 🟡 gold table + dashboard built · alert baselines next ([ADR-012](docs/adr/ADR-012-alert-baselines.md) proposed) |
| 5 | Wk 5 | Partitioning, failure modes, OpenTofu | ⬜ |
| 6 | Wk 6–8 | Cost/security, MCP, synthesis, demo | ⬜ |

## Phase 1 quickstart

Needs Docker and [uv](https://docs.astral.sh/uv/).

```bash
make up          # Redpanda + Console, creates fx.trades (6 partitions) + fx.trades.ground_truth
make register    # register Avro schemas (subjects fx.trades-value, fx.trades.ground_truth-value)
make produce     # ~500 trades/s for 60s with injected anomalies + late/duplicate events
make verify      # real message size, 5-byte header, partition spread, duplicates, episodes
make console     # http://localhost:8080 — browse decoded Avro messages
make test        # unit tests, no broker needed
```

Tune the producer: `make produce ARGS="--rate 1000 --duration 120 --late-pct 0.05"` (see `--help`).

## Phase 2 quickstart (lakehouse spike)

Also needs Java 17+ for Spark. With SDKMAN, `sdk env install` installs the version pinned in `.sdkmanrc`.

```bash
make setup        # checks Java, uv sync, prefetches the Spark Kafka jar + DuckDB extensions
make up           # now also starts Postgres (DuckLake catalog) + Garage (S3, bucket f1-lake)
make register
make stream       # Spark: fx.trades -> DuckLake bronze + silver, one transaction per 5 s batch
make produce      # in a second terminal
make lake-verify  # bronze = Kafka offsets, silver deduped, late trades landed, Parquet file count
make lake-ui      # DuckDB UI on the lake, http://localhost:4213
make compact      # merge small Parquet files, delete replaced ones (schedule it, e.g. hourly)
```

To watch it live, use three pages. Redpanda Console (`make console`, :8080) shows messages arriving in `fx.trades`. Spark UI (http://localhost:4040, Structured Streaming tab) shows input rate and batch duration while `make stream` runs. `make lake-ui` shows the lake tables.

For debug output from any command, prefix it with `F1_LOG_LEVEL=DEBUG`, e.g. `F1_LOG_LEVEL=DEBUG make stream` prints the config in use, the checkpoint state and per-batch decode/write timings.

`make reset` deletes the lake together with the Spark checkpoint. They only make sense as a pair.

`.env` is not committed. Phase 2 adds these keys (generate the secrets with `openssl rand -hex 32`, and the key id as `GK` + `openssl rand -hex 12`):

```bash
POSTGRES_VERSION=17.9-alpine
GARAGE_VERSION=v2.4.1
F1_PG_PASSWORD=<secret>
F1_GARAGE_RPC_SECRET=<64 hex>
F1_S3_KEY_ID=GK<24 hex>
F1_S3_SECRET=<64 hex>
F1_S3_ENDPOINT=localhost:3900       # remove for AWS S3
F1_S3_REGION=garage
F1_S3_USE_SSL=false
F1_S3_URL_STYLE=path
F1_LAKE_DATA_PATH=s3://f1-lake/
F1_LAKE_INLINING_ROW_LIMIT=5000
F1_LAKE_CATALOG="postgres:host=localhost port=15432 dbname=ducklake user=f1 password=${F1_PG_PASSWORD}"
```

## Phase 3 quickstart (alerts)

```bash
make detect       # Spark: fx.trades -> fat_finger + account_burst -> fx.alerts
make produce      # in a second terminal
make grade        # precision and recall against the injected anomalies
```

Known limit: about 94% of `account_burst` alerts were false in the Phase 3 run, because the busiest users cross its flat limit all the time. [ADR-012](docs/adr/ADR-012-alert-baselines.md) proposes the fix: compare each user with the whole market. To try it, with `make stream` running:

```bash
make baselines ARGS="--every-sec 300"               # learn users' usual share of trades from silver -> fx.baselines
make detect ARGS="--rule-version 2 --baselines"     # use it; without a baseline the flat limit applies
```

The first version needs about 7 minutes of trades in silver.

## Phase 4 quickstart (gold + dashboard)

```bash
make gold                          # rebuild gold_pair_minute from silver, check it, publish it
make gold ARGS="--every-sec 30"    # keep it fresh next to `make stream`
make dashboard                     # set up Metabase and print the dashboard link (http://localhost:3000)
```

Add these keys to `.env` (Metabase's password needs a mix of letters and digits):

```bash
METABASE_VERSION=0.65.2-duckdb1.5.6.0   # keep its DuckDB on the version in app/pyproject.toml
F1_METABASE_EMAIL=admin@example.com
F1_METABASE_PASSWORD=<secret>
```

The whole demo, step by step: [docs/demo.md](docs/demo.md).

## Layout

```
docker-compose.yml        Redpanda (Kafka API + Schema Registry) + Console + topic init, Postgres, Garage, Metabase
garage.toml               Garage single-node config (secrets come from .env)
schemas/                  Avro contracts (source of truth): fx_trade, fx_alert, fx_baseline, anomaly_episode
app/                      Python (uv) — one folder per service, plus contracts, connections and tools (see app/README.md)
docs/design/              Design docs, one per phase, plus research notes
docs/adr/                 Architecture Decision Records
```
