import itertools

from src.client_updates import stream_client_updates

SEED_RECORDS = [
    {"client_id": "1111-AAAAA", "record_version": 1},
    {"client_id": "2222-BBBBB", "record_version": 1},
]


def test_repeated_updates_increment_per_client():
    updates = list(itertools.islice(stream_client_updates(SEED_RECORDS, seed=1), 200))

    versions_seen = {}
    for update in updates:
        client_id = update["client_id"]
        versions_seen.setdefault(client_id, []).append(update["record_version"])

    for client_id, versions in versions_seen.items():
        # each client's own version history must be strictly increasing by 1,
        # starting from the seed version + 1 (never resetting back to 2 every time)
        assert versions == list(range(2, 2 + len(versions)))


def test_updates_are_tagged_correctly():
    updates = list(itertools.islice(stream_client_updates(SEED_RECORDS, seed=1), 10))
    assert all(update["event_type"] == "update" for update in updates)
