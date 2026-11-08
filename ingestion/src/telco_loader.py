"""Load the Telco Customer Churn CSV and turn each row into a `clients` topic
seed message matching docs/schemas.md.

Key cleaning decision (see docs/data_dictionary.md): TotalCharges is blank
(whitespace) for 11 rows where tenure == 0. We resolve it here, at the source,
so every downstream consumer always receives a numeric total_charges.
"""
from __future__ import annotations

import datetime as dt
from typing import Iterator

import pandas as pd

from . import config

_COLUMN_RENAME = {
    "customerID": "client_id",
    "gender": "gender",
    "SeniorCitizen": "senior_citizen",
    "Partner": "partner",
    "Dependents": "dependents",
    "tenure": "tenure",
    "PhoneService": "phone_service",
    "MultipleLines": "multiple_lines",
    "InternetService": "internet_service",
    "OnlineSecurity": "online_security",
    "OnlineBackup": "online_backup",
    "DeviceProtection": "device_protection",
    "TechSupport": "tech_support",
    "StreamingTV": "streaming_tv",
    "StreamingMovies": "streaming_movies",
    "Contract": "contract",
    "PaperlessBilling": "paperless_billing",
    "PaymentMethod": "payment_method",
    "MonthlyCharges": "monthly_charges",
    "TotalCharges": "total_charges",
    "Churn": "churn",
}


def load_clean_telco(csv_path: str | None = None) -> pd.DataFrame:
    """Read the raw CSV and return a cleaned, renamed DataFrame."""
    df = pd.read_csv(csv_path or config.RAW_TELCO_CSV)

    # TotalCharges arrives as text; blank-space rows (tenure == 0) become NaN,
    # then we fill them with 0.0 since a brand-new customer has not been billed yet.
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce").fillna(0.0)

    df = df.rename(columns=_COLUMN_RENAME)
    return df[list(_COLUMN_RENAME.values())]


def iter_seed_messages(csv_path: str | None = None) -> Iterator[dict]:
    """Yield one `clients` topic seed message (dict) per customer row."""
    df = load_clean_telco(csv_path)
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    for row in df.to_dict(orient="records"):
        message = dict(row)
        message["event_timestamp"] = now
        message["event_type"] = "seed"
        message["record_version"] = 1
        yield message
