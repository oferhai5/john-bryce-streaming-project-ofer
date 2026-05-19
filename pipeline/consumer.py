"""Stage 1B — Consumer."""
from __future__ import annotations

import json

from kafka import KafkaConsumer

from pipeline import config


def run_consumer(group_id: str, max_records: int) -> list[dict]:
    """Consume up to ``max_records`` events as a member of ``group_id``."""

    consumer = KafkaConsumer(
        config.PAGEVIEWS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=10000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    events: list[dict] = []

    for record in consumer:
        events.append(record.value)

        if len(events) >= max_records:
            break

    consumer.close()

    return events