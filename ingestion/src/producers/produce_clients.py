"""Publish the `clients` topic: one seed message per Telco customer, then a
configurable number of simulated update messages.

Usage:
    python -m src.producers.produce_clients --updates 20 --interval 1
"""
from __future__ import annotations

import argparse
import itertools
import time

from .. import config
from ..client_updates import stream_client_updates
from ..telco_loader import iter_seed_messages
from .kafka_client import build_producer


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--updates", type=int, default=0, help="number of simulated update messages to send after the seed load")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds to wait between update messages")
    args = parser.parse_args()

    producer = build_producer()
    seed_records = list(iter_seed_messages())

    print(f"Publishing {len(seed_records)} seed client records to topic '{config.TOPIC_CLIENTS}'")
    for record in seed_records:
        producer.send(config.TOPIC_CLIENTS, key=record["client_id"], value=record)
    producer.flush()
    print("Seed load done.")

    if args.updates > 0:
        print(f"Publishing {args.updates} simulated update records...")
        updates = itertools.islice(
            stream_client_updates(seed_records, seed=config.RANDOM_SEED), args.updates
        )
        for record in updates:
            producer.send(config.TOPIC_CLIENTS, key=record["client_id"], value=record)
            producer.flush()
            print(f"  sent update for {record['client_id']} (version {record['record_version']})")
            time.sleep(args.interval)

    producer.close()


if __name__ == "__main__":
    main()
