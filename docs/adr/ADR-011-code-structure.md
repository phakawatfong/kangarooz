# ADR-011: Code structure — service folders, one build

Status: Accepted    Date: 2026-12-26    Owner: Kids

## Decision

**One folder per running service, in one repo with one build.** Services meet only through Kafka topics and lake tables. Code they have in common is split by purpose into `contracts/` (what they agreed on) and `connections/` (how to reach each system). SQL lives in `.sql` files next to the service that runs it.

## 1. Driving requirement

**A contributor should find the code for one part of the system without knowing the tools first, and someone who knows SQL but not Python should be able to change a transformation.**

Constraints that apply: C1 (one laptop), C3 (one operator), and ADR-001 (the alert path and the lake path stay separate). Before this change the detector imported the lakehouse package just to start Spark.

## 2. Alternatives considered

| Option | Rejected because |
|---|---|
| Keep the packages, only extract the SQL | Leaves the detector → lakehouse import, and the folders don't show what runs |
| `domain` / `application` / `infrastructure` layers in every package | Hard to follow: the same three names repeated per package, and mostly interfaces with one implementation |
| Folders by category (`jobs`, `transforms`, `connectors`) | One pipeline is spread over several folders |
| Full microservices: own dependencies, image and deployment each | Five builds for one operator, with no second team to benefit |
| One `shared/` folder | The name says who uses the code, not what it does, and it tends to collect everything |
| dbt for the SQL | A framework for one gold model, and silver must commit inside the stream's transaction. Revisit with ADR-007 |

## 3. Deciding axis

**It came down to showing the real boundaries vs enforcing them at deployment, and showing them was enough because one person deploys everything.** The processes were already separate at run time. The folders now say so.

The rules, checked by `app/tests/test_architecture.py`:
- A service never imports another service.
- `contracts/` and `connections/` never import a service, and hold no business rules.
- `tools/` may import services, because it checks and grades them.

Ingest and gold share the lake on purpose. In microservice terms that is a shared database; in a lakehouse it is the point. Silver's columns are the contract between them. Alert rules stay in PySpark: they take parameters, share one alert shape, and tests run them as plain functions.

## 4. What I gave up

1. Services can't pin different versions of a dependency, or be deployed alone.
2. A change in `contracts/` reaches every service at once, with no versioned rollout inside the repo.
3. Commits and PRs from before the change use the old paths (mapping below).

## 5. What would change my mind

Split a service into its own build when a second team owns it, its dependencies conflict with the others, or it must scale or deploy on its own.

## Where the old code went

| Before | Now (under `app/`) |
|---|---|
| `fx_producer/` | `services/trade_simulator/` |
| `lakehouse/stream.py`, `lakehouse/lake.py` | `services/lake_ingest/` |
| `lakehouse/config.py`, `connect()` | `connections/lake.py` |
| `spark_session()` | `connections/stream_engine.py` |
| `detector/job.py`, `detector/rules.py` | `services/alert_detector/` |
| `contract/avro_codec.py` | `contracts/message_format.py` |
| `contract/kafka.py` | `contracts/topics.py`, `connections/message_broker.py` |
| `fx_producer/verify.py`, `fx_producer/register_schemas.py` | `tools/check_kafka.py`, `tools/register_schemas.py` |
| `lakehouse/verify.py`, `compact.py`, `ui.py`, `prefetch.py` | `tools/check_lake.py`, `compact_lake.py`, `lake_ui.py`, `prefetch.py` |
| `detector/grade.py` | `tools/grade_alerts.py` |

`make` targets kept their names.

## Proof that behaviour didn't change (2026-12-26)

The same 132,252 Kafka messages went through the old and the new code. Both gave the same 429 `alert_id`s, and identical bronze rows, silver rows (131,581) and table columns. Precision, recall and latency from the grader matched.
