from src.telco_loader import iter_seed_messages, load_clean_telco


def test_load_clean_telco_has_no_blank_total_charges():
    df = load_clean_telco()
    assert df["total_charges"].dtype.kind == "f"
    assert df["total_charges"].isnull().sum() == 0


def test_load_clean_telco_client_ids_unique():
    df = load_clean_telco()
    assert df["client_id"].is_unique


def test_iter_seed_messages_shape():
    messages = list(iter_seed_messages())
    assert len(messages) == 7043
    first = messages[0]
    assert first["event_type"] == "seed"
    assert first["record_version"] == 1
    assert "client_id" in first
