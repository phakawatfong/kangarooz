"""The names of the message topics every service agrees on (Kafka topics, on Redpanda)."""

TRADES_TOPIC = "fx.trades"
GROUND_TRUTH_TOPIC = "fx.trades.ground_truth"
ALERTS_TOPIC = "fx.alerts"
BASELINES_TOPIC = "fx.baselines"


def value_subject(topic: str) -> str:
    """Schema Registry subject for a topic's values (TopicNameStrategy)."""
    return f"{topic}-value"
