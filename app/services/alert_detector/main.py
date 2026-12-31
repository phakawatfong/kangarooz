"""Spark detector (D1: its own process): fx.trades -> fat_finger + account_burst -> fx.alerts.

    uv run python -m services.alert_detector.main [--rule-version 4] [--trigger "1 second"]
                                                [--no-baselines [--slide "2 seconds"]]

account_burst compares each user with the market, using the shares in fx.baselines (ADR-012). --no-baselines goes back
to the flat limit, for comparison.

Each rule is its own query with its own checkpoint under .checkpoints/detector/. Delete a rule's checkpoint to
replay it from the earliest offset (Q3); a new --rule-version or --slide starts a fresh checkpoint by itself.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from connections.message_broker import KafkaConfig, registered_schema_id
from connections.stream_engine import spark_session
from contracts.message_format import ALERT_SCHEMA, BASELINE_SCHEMA, TRADE_SCHEMA
from contracts.topics import ALERTS_TOPIC, BASELINES_TOPIC, TRADES_TOPIC
from logs import setup_logging

from .baselines import BaselineReader, share_rows
from .rules import (RULE_VERSION, account_burst, account_burst_vs_market, decode_trades, fat_finger, to_kafka,
                    user_and_market_counts)

CHECKPOINTS = Path(__file__).resolve().parents[2] / ".checkpoints" / "detector"
PROGRESS_EVERY_S = 10


def _progress(query: StreamingQuery) -> str:
    """One line from the last micro-batch: size, duration, and state (Q2) for the window rule."""
    progress = query.lastProgress
    if not progress:
        return f"{query.name}: no batch yet"
    line = (f"{query.name}: batch {progress['batchId']} rows={progress['numInputRows']} "
            f"duration={progress['durationMs'].get('triggerExecution', 0)} ms")
    for state in progress.get("stateOperators", []):
        line += (f" state_rows={state['numRowsTotal']} state_bytes={state['memoryUsedBytes']}"
                 f" dropped_by_watermark={state['numRowsDroppedByWatermark']}")
    return line


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rule-version", type=int, default=RULE_VERSION)
    parser.add_argument("--slide", help='account_burst slide, e.g. "2 seconds"; omit for tumbling')
    parser.add_argument("--trigger", help='processing-time trigger, e.g. "1 second"; omit for as-fast-as-possible (D5)')
    parser.add_argument("--baselines", action=argparse.BooleanOptionalAction, default=True,
                        help="account_burst compares each user with the market (ADR-012); --no-baselines = flat limit")
    args = parser.parse_args()
    if args.baselines and args.slide:
        parser.error("--slide needs --no-baselines: the market comparison works with tumbling windows only")
    if not args.baselines and args.rule_version == RULE_VERSION:
        parser.error(f"--no-baselines is another rule: give it its own --rule-version, not {RULE_VERSION}")
    setup_logging()
    kafka_config = KafkaConfig.from_env()
    trade_schema_id = registered_schema_id(kafka_config, TRADES_TOPIC, TRADE_SCHEMA)
    alert_schema_id = registered_schema_id(kafka_config, ALERTS_TOPIC, ALERT_SCHEMA)

    spark = spark_session("f1-detector")
    # Each shuffle partition saves its state in every micro-batch, and the default 200 is far more than this volume
    # needs. The load test sets the production value. Fixed by the first run: Spark stores it in the checkpoint.
    spark.conf.set("spark.sql.shuffle.partitions", 6)
    trades = decode_trades(spark.readStream.format("kafka")
                           .option("kafka.bootstrap.servers", kafka_config.bootstrap_servers)
                           .option("subscribe", TRADES_TOPIC)
                           .option("startingOffsets", "earliest")
                           .option("failOnDataLoss", "true")
                           .load(), trade_schema_id)

    suffix = f"v{args.rule_version}" + (f"-slide-{args.slide.replace(' ', '')}" if args.slide else "")

    to_alerts_topic = {"kafka.bootstrap.servers": kafka_config.bootstrap_servers, "topic": ALERTS_TOPIC}

    def start(rule: str, writer: DataStreamWriter, output_mode: str) -> StreamingQuery:
        writer = (writer.queryName(f"{rule}-{suffix}")
                  .option("checkpointLocation", str(CHECKPOINTS / f"{rule}-{suffix}"))
                  .outputMode(output_mode))
        if args.trigger:
            writer = writer.trigger(processingTime=args.trigger)
        return writer.start()

    def alerts_writer(alerts: DataFrame) -> DataStreamWriter:
        return to_kafka(alerts, alert_schema_id).writeStream.format("kafka").options(**to_alerts_topic)

    def market_writer(baselines: BaselineReader) -> DataStreamWriter:
        def shares_table() -> DataFrame:
            versions = baselines.versions
            print(f"baselines: {len(versions)} versions, newest effective from {versions[-1]['effective_from']}"
                  if versions else "baselines: none published yet, using the flat limit", flush=True)
            return spark.createDataFrame(share_rows(versions), "user_id string, share double, valid_from timestamp, "
                                                               "valid_until timestamp").cache()

        shares = shares_table()

        def send_alerts(counts: DataFrame, _batch_id: int) -> None:
            nonlocal shares
            if baselines.fetch_new():
                shares.unpersist()
                shares = shares_table()
            alerts = account_burst_vs_market(counts, shares, args.rule_version)
            to_kafka(alerts, alert_schema_id).write.format("kafka").options(**to_alerts_topic).save()
        return user_and_market_counts(trades).writeStream.foreachBatch(send_alerts)

    if args.baselines:
        baseline_schema_id = registered_schema_id(kafka_config, BASELINES_TOPIC, BASELINE_SCHEMA)
        account_burst_writer = market_writer(BaselineReader(kafka_config, baseline_schema_id))
    else:
        account_burst_writer = alerts_writer(account_burst(trades, args.rule_version, args.slide))

    queries = [
        start("fat_finger", alerts_writer(fat_finger(trades, args.rule_version)), "append"),
        # D3: update mode emits at the first trigger past the threshold; append would wait for the watermark (>= 40 s).
        start("account_burst", account_burst_writer, "update"),
    ]
    print(f"detecting on {TRADES_TOPIC} -> {ALERTS_TOPIC} ({suffix}, trigger={args.trigger or 'asap'}); Ctrl+C to stop",
          flush=True)
    while all(query.isActive for query in queries):
        time.sleep(PROGRESS_EVERY_S)
        for query in queries:
            print(_progress(query), flush=True)
    for query in queries:
        if query.exception():
            raise SystemExit(f"{query.name} failed: {query.exception()}")


if __name__ == "__main__":
    main()
