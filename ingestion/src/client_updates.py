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
    as the initial state. Each client's own latest version is tracked here, so
    repeated updates to the same client increment 1 -> 2 -> 3 -> ... instead of
    always bouncing back to the seed version."""
    rng = random.Random(seed)
    current_state = {record["client_id"]: record for record in seed_records}
    client_ids = list(current_state.keys())
    while True:
        client_id = rng.choice(client_ids)
        updated = _apply_random_change(rng, current_state[client_id])
        current_state[client_id] = updated
        yield updated
