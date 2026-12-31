"""Learn each user's usual share of trades from silver, check it, then publish it as one version to fx.baselines.

    uv run python -m services.baseline_builder.main                    # one version
    uv run python -m services.baseline_builder.main --every-sec 3600   # keep running

The SQL is in ./sql. If a run fails, nothing is published and the detector keeps using the last version (ADR-012).
"""

from __future__ import annotations

import argparse
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
from confluent_kafka import Producer

from connections.lake import LakeConfig, connect
from connections.message_broker import KafkaConfig, registered_schema_id
from contracts.message_format import BASELINE_SCHEMA, encode, registry_header
from contracts.topics import BASELINES_TOPIC
from logs import setup_logging

USER_SHARE = (Path(__file__).parent / "sql" / "user_share.sql").read_text()

HISTORY = timedelta(minutes=60)
NEWEST_SKIPPED = timedelta(minutes=2)  # the newest windows are still filling
LEAD = timedelta(minutes=1)            # a version must reach the detector before the first window that uses it
MIN_WINDOWS = 30                       # 5 minutes of trades


def learn_shares(db: duckdb.DuckDBPyConnection, now: datetime) -> dict:
    """One baseline version (schemas/fx_baseline.avsc). Raises ValueError if it isn't fit to publish."""
    history_end = datetime.fromtimestamp((now - NEWEST_SKIPPED).timestamp() // 10 * 10, timezone.utc)
    history_start = history_end - HISTORY
    rows = db.execute(USER_SHARE, {"history_start": history_start, "history_end": history_end}).fetchall()
    windows = rows[0][2] if rows else 0
    user_share = {user_id: share for user_id, share, _ in rows}
    if windows < MIN_WINDOWS:
        raise ValueError(f"only {windows} windows of trades since {history_start:%H:%M:%S} UTC, need {MIN_WINDOWS}")
    # A share that is too high hides real bursts. All usual shares together can't be far above the whole market.
    if sum(user_share.values()) > 1.1:
        raise ValueError(f"the shares add up to {sum(user_share.values()):.2f}, expected at most about 1")
    return {"effective_from": now + LEAD, "computed_at": now, "history_start": history_start,
            "history_end": history_end, "user_share": user_share}


def publish(producer: Producer, schema_id: int, baseline: dict) -> None:
    """Return only once the broker has the message."""
    errors = []
    producer.produce(BASELINES_TOPIC, value=registry_header(schema_id) + encode(baseline, BASELINE_SCHEMA),
                     on_delivery=lambda error, _message: errors.append(error) if error else None)
    if producer.flush(30) or errors:
        raise RuntimeError(f"baseline not delivered: {errors or 'timed out'}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Learn users' usual share of trades and publish it")
    parser.add_argument("--every-sec", type=float, default=0,
                        help="repeat, waiting N seconds between runs; 0 = run once (default: %(default)s)")
    args = parser.parse_args()
    setup_logging()
    kafka_config, lake_config = KafkaConfig.from_env(), LakeConfig.from_env()
    schema_id = registered_schema_id(kafka_config, BASELINES_TOPIC, BASELINE_SCHEMA)
    producer = Producer({"bootstrap.servers": kafka_config.bootstrap_servers, "acks": "all",
                         "enable.idempotence": True})
    while True:
        try:
            with connect(lake_config) as db:  # a new connection per run, so the job recovers when the lake comes back
                baseline = learn_shares(db, datetime.now(timezone.utc))
            publish(producer, schema_id, baseline)
            print(f"published shares for {len(baseline['user_share'])} users, "
                  f"effective from {baseline['effective_from']:%Y-%m-%d %H:%M:%S} UTC", flush=True)
        except (ValueError, duckdb.Error) as problem:
            if not args.every_sec:
                raise
            print(f"nothing published, the last version stays in use: {type(problem).__name__}"
                  + (f": {problem}" if isinstance(problem, ValueError) else ""),  # lake errors can hold the password
                  flush=True)
        if not args.every_sec:
            return
        time.sleep(args.every_sec)


if __name__ == "__main__":
    main()
