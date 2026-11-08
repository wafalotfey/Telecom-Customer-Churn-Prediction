"""Simulate client account changes (plan/contract/billing updates) over time.

The Telco CSV is a static snapshot. The cahier des charges requires the
`clients` topic to also carry updates, so Person 2 can demonstrate Hudi
upserts. This module picks a random existing client record and mutates a
few fields, bumping `record_version`.
"""
from __future__ import annotations

import copy
import datetime as dt
import random
from typing import Dict, Iterator, List

CONTRACTS = ["Month-to-month", "One year", "Two year"]


def _apply_random_change(rng: random.Random, base_record: dict) -> dict:
    updated = copy.deepcopy(base_record)
    updated["contract"] = rng.choice(CONTRACTS)
    updated["monthly_charges"] = round(rng.uniform(20.0, 120.0), 2)
    updated["event_timestamp"] = dt.datetime.now(dt.timezone.utc).isoformat()
    updated["event_type"] = "update"
    updated["record_version"] = base_record.get("record_version", 1) + 1
    return updated


def stream_client_updates(
    seed_records: List[Dict], seed: int
) -> Iterator[dict]:
    """Infinite generator of `clients` topic update messages, one per call to
    next(). `seed_records` is the list of seed messages from telco_loader, used
    as the base state to mutate from (keyed implicitly by client_id)."""
    rng = random.Random(seed)
    while True:
        base = rng.choice(seed_records)
        yield _apply_random_change(rng, base)
