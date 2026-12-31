# The code (Python + SQL)

Each folder in `services/` is one running process. To follow one, start at its `main.py`. Run everything with `make` from the repo root.

| Folder | Question it answers |
|---|---|
| `services/trade_simulator/` | Where do the synthetic trades come from? |
| `services/lake_ingest/` | How do trades get into bronze and silver? |
| `services/alert_detector/` | When does a trade raise an alert? |
| `services/baseline_builder/` | What is normal for each user? |
| `services/gold_builder/` | How are the per-minute prices and volumes computed? |
| `services/dashboard/` | What do people see? (start at `metabase_setup.py`) |
| `contracts/` | What did the services agree on? A change here affects all of them |
| `connections/` | How do we reach the broker, the lake and the stream engine? |
| `tools/` | How do I check, grade or maintain it? |

A service never imports another service (`tests/test_architecture.py` checks this). Why it is built this way: [ADR-011](../docs/adr/ADR-011-code-structure.md).

## I want to change...

| What | Open | Tool behind it | Used by | Then run |
|---|---|---|---|---|
| A calculation or cleaning step | `services/<name>/sql/*.sql` | SQL (DuckDB) | that service | `make test` |
| A chart on the dashboard | `services/dashboard/sql/*.sql`, `metabase_setup.py` | Metabase | the dashboard | `make dashboard` |
| An alert rule or its threshold | `services/alert_detector/rules.py` | Spark | the detector | `make test`, then `make grade` |
| Topic names | `contracts/topics.py`, `docker-compose.yml` | Redpanda (Kafka) | every service that sends or reads messages | `make test`, then the full stack |
| How messages are packed and read | `contracts/message_format.py`, `/schemas` | Avro | same | `make test`, `make register` |
| The broker address or client settings | `.env`, `connections/message_broker.py` | Kafka client | simulator, ingest, detector, tools | `make verify` |
| Where the tables and files live | `.env`, `connections/lake.py` | DuckLake + DuckDB | ingest, lake tools | `make lake-verify` |
| Streaming memory, time zone, packages | `connections/stream_engine.py` | Spark | ingest, detector | `make stream`, `make detect` |

Settings are read in one place per system, `KafkaConfig.from_env()` and `LakeConfig.from_env()`, one line per variable. `F1_LOG_LEVEL=DEBUG` in front of any command prints debug lines.
