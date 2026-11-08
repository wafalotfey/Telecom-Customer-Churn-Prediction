"""Publish simulated CDR events to the `cdr` topic, continuously, at a fixed
rate, until interrupted (Ctrl+C) or --count is reached.

Usage:
    python -m src.producers.produce_cdr --count 100 --rate 5
"""
from __future__ import annotations

import argparse
import itertools
import time

from .. import config
from ..cdr_simulator import stream_cdr_events
from ..telco_loader import load_clean_telco
from .kafka_client import build_producer


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=0, help="number of events to send, 0 = run forever")
    parser.add_argument("--rate", type=float, default=5.0, help="events per second")
    args = parser.parse_args()

    client_ids = load_clean_telco()["client_id"].tolist()
    producer = build_producer()
    events = stream_cdr_events(client_ids, seed=config.RANDOM_SEED)
    if args.count > 0:
        events = itertools.islice(events, args.count)

    delay = 1.0 / args.rate if args.rate > 0 else 0.0
    sent = 0
    try:
        for event in events:
            producer.send(config.TOPIC_CDR, key=event["client_id"], value=event)
            sent += 1
            if sent % 50 == 0:
                producer.flush()
                print(f"sent {sent} cdr events")
            if delay:
                time.sleep(delay)
    except KeyboardInterrupt:
        print("stopped by user")
    finally:
        producer.flush()
        producer.close()
        print(f"total sent: {sent}")


if __name__ == "__main__":
    main()
