from src.cdr_simulator import generate_cdr_events

CLIENT_IDS = ["1111-AAAAA", "2222-BBBBB", "3333-CCCCC"]


def test_generate_cdr_events_count():
    events = generate_cdr_events(CLIENT_IDS, num_events=50, seed=1)
    assert len(events) == 50


def test_generate_cdr_events_reference_known_clients():
    events = generate_cdr_events(CLIENT_IDS, num_events=50, seed=1)
    assert all(event["client_id"] in CLIENT_IDS for event in events)


def test_generate_cdr_events_valid_call_types():
    events = generate_cdr_events(CLIENT_IDS, num_events=50, seed=1)
    assert all(event["call_type"] in {"voice", "sms", "data"} for event in events)


def test_generate_cdr_events_unique_event_ids():
    events = generate_cdr_events(CLIENT_IDS, num_events=200, seed=1)
    event_ids = [event["event_id"] for event in events]
    assert len(event_ids) == len(set(event_ids))
