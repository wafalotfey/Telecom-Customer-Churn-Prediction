"""Factory for a JSON-serializing Kafka producer, shared by both topic
producers so connection settings live in one place."""
from __future__ import annotations

import json

from kafka import KafkaProducer

from .. import config


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
        acks="all",
        retries=5,
    )
