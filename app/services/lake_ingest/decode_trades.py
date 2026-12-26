"""Turn a batch of raw Kafka messages into trade rows, keeping where each one came from."""

from __future__ import annotations

import pyarrow as pa

from contracts.message_format import REGISTRY_HEADER_BYTES, TRADE_SCHEMA, decode, registry_header

TRADE_ARROW = pa.schema([
    ("trade_id", pa.string()),
    ("user_id", pa.string()),
    ("currency_pair", pa.string()),
    ("side", pa.string()),
    ("rate", pa.decimal128(18, 8)),
    ("base_amount", pa.decimal128(18, 8)),
    ("event_timestamp", pa.timestamp("ms", "UTC")),
])


def decode_batch(kafka_rows: pa.Table, schema_id: int) -> pa.Table:
    """Kafka columns (value, kafka_partition, kafka_offset, kafka_timestamp) -> trade columns + lineage.

    Fails loudly on any record not written with `schema_id`: quarantine arrives in Phase 3.
    """
    header = registry_header(schema_id)
    rows = []
    for value, offset in zip(kafka_rows["value"].to_pylist(), kafka_rows["kafka_offset"].to_pylist()):
        if value[:REGISTRY_HEADER_BYTES] != header:
            raise ValueError(f"offset {offset}: header {value[:REGISTRY_HEADER_BYTES].hex()} != {header.hex()}")
        rows.append(decode(value[REGISTRY_HEADER_BYTES:], TRADE_SCHEMA))
    trades = pa.Table.from_pylist(rows, schema=TRADE_ARROW)
    for name in ("kafka_partition", "kafka_offset", "kafka_timestamp"):
        trades = trades.append_column(name, kafka_rows[name])
    return trades
