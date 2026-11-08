"""Plain Kafka consumer used only to sanity-check that producers are actually
publishing readable messages, before trusting the heavier Spark job.

Usage:
    python -m src.consumers.verify_consumer clients --max-messages 5
    python -m src.consumers.verify_consumer cdr --max-messages 5
"""
from __future__ import annotations

import argparse
import json

from kafka import KafkaConsumer

from .. import config


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("topic", choices=["clients", "cdr"])
    parser.add_argument("--max-messages", type=int, default=10)
    args = parser.parse_args()

    topic_name = config.TOPIC_CLIENTS if args.topic == "clients" else config.TOPIC_CDR

    consumer = KafkaConsumer(
        topic_name,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        consumer_timeout_ms=10_000,
    )

    count = 0
    for message in consumer:
        print(message.value)
        count += 1
        if count >= args.max_messages:
            break

    print(f"read {count} messages from '{topic_name}'")
    consumer.close()


if __name__ == "__main__":
    main()
