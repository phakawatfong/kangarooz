"""The baseline versions the detector compares users with, read from fx.baselines and kept in memory.

The detector never reads the lake, so alerts continue on the last version when the lake is down (ADR-012).
"""

from __future__ import annotations

from datetime import datetime

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Message, TopicPartition

from connections.message_broker import KafkaConfig
from contracts.message_format import BASELINE_SCHEMA, REGISTRY_HEADER_BYTES, decode, registry_header
from contracts.topics import BASELINES_TOPIC

ShareRow = tuple[str, float, datetime, datetime | None]


def share_rows(versions: list[dict]) -> list[ShareRow]:
    """(user_id, share, valid_from, valid_until) per user and version. A version ends where the next one starts."""
    ordered = sorted(versions, key=lambda version: version["effective_from"])
    ends = [version["effective_from"] for version in ordered[1:]] + [None]
    return [(user_id, share, version["effective_from"], end)
            for version, end in zip(ordered, ends) for user_id, share in version["user_share"].items()]


class BaselineReader:
    """Every version still in the topic, oldest first: a replay needs the old ones."""

    def __init__(self, kafka_config: KafkaConfig, schema_id: int):
        self.versions: list[dict] = []
        self._header = registry_header(schema_id)
        # No consumer group: every start reads the whole topic, which has one partition.
        self._consumer = Consumer({"bootstrap.servers": kafka_config.bootstrap_servers, "group.id": "unused",
                                   "enable.auto.commit": False})
        partition = TopicPartition(BASELINES_TOPIC, 0, OFFSET_BEGINNING)
        first, end = self._consumer.get_watermark_offsets(partition, timeout=30)
        self._consumer.assign([partition])
        # Don't judge any window before all published versions are here.
        while len(self.versions) < end - first:
            message = self._consumer.poll(30)
            if message is None:
                raise RuntimeError(f"read {len(self.versions)} of {end - first} baseline versions, then nothing for 30 s")
            self._add(message)

    def _add(self, message: Message) -> None:
        if message.error():
            raise KafkaException(message.error())
        value = message.value()
        if value[:REGISTRY_HEADER_BYTES] != self._header:
            raise ValueError(f"baseline at offset {message.offset()} was written with another schema")
        self.versions.append(decode(value[REGISTRY_HEADER_BYTES:], BASELINE_SCHEMA))

    def fetch_new(self) -> bool:
        """Add versions that have arrived since the last call, without waiting. True if there were any."""
        before = len(self.versions)
        while (message := self._consumer.poll(0)) is not None:
            self._add(message)
        return len(self.versions) > before
