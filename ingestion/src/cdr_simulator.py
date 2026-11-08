"""Reproducible CDR (Call Detail Record) event simulator.

CDR events are synthetic: a seeded random number generator decides which
client makes an event, what type it is, and its duration/volume. This is
pedagogical data, not a model of real network traffic (see docs/schemas.md).
"""
from __future__ import annotations

import datetime as dt
import random
import uuid
from typing import Iterable, Iterator, List

CALL_TYPES = ["voice", "sms", "data"]
CALL_TYPE_WEIGHTS = [0.5, 0.3, 0.2]


def _make_event(rng: random.Random, client_id: str) -> dict:
    call_type = rng.choices(CALL_TYPES, weights=CALL_TYPE_WEIGHTS, k=1)[0]

    duration_seconds = 0
    data_volume_mb = 0.0
    if call_type == "voice":
        duration_seconds = rng.randint(5, 1800)
    elif call_type == "sms":
        duration_seconds = 0
    else:  # data
        data_volume_mb = round(rng.uniform(0.1, 500.0), 2)

    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "client_id": client_id,
        "event_timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
        "call_type": call_type,
        "duration_seconds": duration_seconds,
        "data_volume_mb": data_volume_mb,
    }


def generate_cdr_events(
    client_ids: List[str], num_events: int, seed: int
) -> List[dict]:
    """Generate a fixed, reproducible batch of `num_events` CDR events spread
    across `client_ids`. Same seed + same client_ids -> same output, except
    for `event_timestamp` (wall clock) and `event_id` (drawn from the seeded
    RNG, so still deterministic given the seed)."""
    rng = random.Random(seed)
    return [
        _make_event(rng, rng.choice(client_ids))
        for _ in range(num_events)
    ]


def stream_cdr_events(
    client_ids: Iterable[str], seed: int
) -> Iterator[dict]:
    """Infinite generator of CDR events, one per call to next(). Used by the
    producer script to keep publishing without pre-allocating a batch size."""
    rng = random.Random(seed)
    client_ids = list(client_ids)
    while True:
        yield _make_event(rng, rng.choice(client_ids))
