# Kafka message schemas (Person 1 contract)

Join key across both topics: `client_id` (= Telco `customerID`, format `\d{4}-[A-Z]{5}`).

## Topic `clients`

Emitted once per known customer at startup (seed load), then again whenever a simulated
account change happens (plan/contract change, billing update).

```json
{
  "client_id": "7590-VHVEG",
  "event_timestamp": "2026-11-08T10:15:00Z",
  "event_type": "seed",
  "record_version": 1,
  "gender": "Female",
  "senior_citizen": 0,
  "partner": "Yes",
  "dependents": "No",
  "tenure": 1,
  "phone_service": "No",
  "multiple_lines": "No phone service",
  "internet_service": "DSL",
  "online_security": "No",
  "online_backup": "Yes",
  "device_protection": "No",
  "tech_support": "No",
  "streaming_tv": "No",
  "streaming_movies": "No",
  "contract": "Month-to-month",
  "paperless_billing": "Yes",
  "payment_method": "Electronic check",
  "monthly_charges": 29.85,
  "total_charges": 29.85,
  "churn": "No"
}
```

- `event_type`: `"seed"` (initial load from Telco CSV) or `"update"` (simulated change).
- `record_version`: increments on every update for the same `client_id`. Lets Person 2's
  Hudi table upsert on `client_id` and keep the latest version.
- `total_charges`: always a numeric JSON value (fixed at the source — the raw CSV's
  blank-string issue for `tenure == 0` is resolved before publishing, not passed downstream).

## Topic `cdr`

One message per simulated call/usage event.

```json
{
  "event_id": "b3f1c2a0-5e2d-4b3a-9c1a-000000000001",
  "client_id": "7590-VHVEG",
  "event_timestamp": "2026-11-08T10:16:42Z",
  "call_type": "voice",
  "duration_seconds": 184,
  "data_volume_mb": 0.0
}
```

- `event_id`: UUID, unique per event (dedup key for Person 2's Silver table).
- `client_id`: must reference an existing `clients` record.
- `call_type`: `"voice"` | `"sms"` | `"data"`.
- `duration_seconds`: call length (0 for sms/data).
- `data_volume_mb`: data usage (0 for voice/sms).

## Notes / limits

CDR events are synthetically generated (seeded RNG), not real network traffic. They do not
reproduce real call patterns or network effects — documented per cahier des charges section 4.1.
