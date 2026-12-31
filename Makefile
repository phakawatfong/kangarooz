# F1 commands. Run from the repo root.
PY := cd app && uv run --env-file ../.env

.PHONY: help setup up down reset topics register produce produce-dry verify stream detect grade lake-verify gold baselines dashboard lake-ui compact test console logs

help:            ## list commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

setup:           ## check Java 17+, install Python deps, prefetch the Spark jar + DuckDB extensions
	@java="$${JAVA_HOME:+$$JAVA_HOME/bin/}java"; \
	if [ -n "$$JAVA_HOME" ] && [ ! -x "$$java" ]; then \
	  echo "JAVA_HOME=$$JAVA_HOME has no bin/java. Fix or unset it in your shell profile."; exit 1; fi; \
	v=$$("$$java" -version 2>&1 | awk -F'"' '/version/ {split($$2, a, "."); print a[1]}'); \
	if [ -z "$$v" ] || [ "$$v" -lt 17 ]; then \
	  echo "Spark needs Java 17+ (found: $${v:-none}). With SDKMAN: sdk env install (reads .sdkmanrc)."; exit 1; fi; \
	echo "java $$v ok ($$java)"
	cd app && uv sync
	$(PY) python -m tools.prefetch

up:              ## start Redpanda, Console, Postgres, Garage and create topics
	docker compose up -d
	docker compose logs init-topics

down:            ## stop the stack (keeps data)
	docker compose down

reset:           ## stop and DELETE all data (Redpanda, lake catalog + files, Spark checkpoint)
	docker compose down -v
	rm -rf app/.checkpoints

register:        ## register Avro schemas + BACKWARD compatibility
	$(PY) python -m tools.register_schemas

produce:         ## run the producer (override: make produce ARGS="--rate 1000 --duration 120")
	$(PY) python -m services.trade_simulator.main $(ARGS)

produce-dry:     ## producer without Kafka: samples + Avro sizes
	$(PY) python -m services.trade_simulator.main --dry-run --duration 5 $(ARGS)

verify:          ## check size, header, partitions, duplicates, ground truth
	$(PY) python -m tools.check_kafka

stream:          ## Spark sink: fx.trades -> DuckLake bronze + silver (Ctrl+C to stop)
	$(PY) python -m services.lake_ingest.main

detect:          ## Spark detector: fx.trades -> rules -> fx.alerts (override: make detect ARGS="--rule-version 5 --no-baselines")
	$(PY) python -m services.alert_detector.main $(ARGS)

grade:           ## precision/recall + p95 latency of fx.alerts vs ground truth (override: make grade ARGS="--rule-version 5")
	$(PY) python -m tools.grade_alerts $(ARGS)

lake-verify:     ## check the lake against Kafka: counts, dedupe, late events, small files
	$(PY) python -m tools.check_lake

gold:            ## rebuild gold_pair_minute from silver and check it (keep running: make gold ARGS="--every-sec 30")
	$(PY) python -m services.gold_builder.main $(ARGS)

baselines:       ## learn users' usual share of trades from silver -> fx.baselines (keep running: make baselines ARGS="--every-sec 3600")
	$(PY) python -m services.baseline_builder.main $(ARGS)

dashboard:       ## set up the Metabase dashboard on gold (http://localhost:3000; safe to rerun)
	$(PY) python -m services.dashboard.metabase_setup

compact:         ## merge small lake files + delete replaced ones (override: make compact ARGS="--keep-hours 0")
	$(PY) python -m tools.compact_lake $(ARGS)

lake-ui:          ## DuckDB UI on the lake at http://localhost:4213 (Spark UI: :4040, Console: :8080)
	$(PY) python -m tools.lake_ui

test:            ## unit tests (no broker needed)
	$(PY) pytest -q

console:         ## open Redpanda Console
	open http://localhost:8080 || xdg-open http://localhost:8080

logs:            ## tail broker logs
	docker compose logs -f redpanda
