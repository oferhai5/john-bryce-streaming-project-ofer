"""Stage 1A — Producer."""
from __future__ import annotations

import json
import time

from kafka import KafkaProducer

from pipeline import config


_producer: KafkaProducer | None = None


def _get_producer() -> KafkaProducer:
    global _producer

    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: str(k).encode("utf-8"),
            retries=5,
        )

    return _producer


def send_event(event: dict) -> None:
    """Send one pageview event to Kafka."""
    producer = _get_producer()

    # wait briefly for topic metadata propagation
    producer.partitions_for(config.PAGEVIEWS_TOPIC)
    time.sleep(0.2)

    future = producer.send(
        config.PAGEVIEWS_TOPIC,
        key=event["user_id"],
        value=event,
    )

    future.get(timeout=10)

    producer.flush()