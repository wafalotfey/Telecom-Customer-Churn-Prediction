"""Shared configuration for ingestion scripts. Values come from environment
variables (see repo root .env.example) with sane local defaults."""
import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_CLIENTS = os.environ.get("TOPIC_CLIENTS", "clients")
TOPIC_CDR = os.environ.get("TOPIC_CDR", "cdr")

RANDOM_SEED = int(os.environ.get("CDR_RANDOM_SEED", "42"))

RAW_TELCO_CSV = os.environ.get(
    "RAW_TELCO_CSV",
    os.path.join(os.path.dirname(__file__), "..", "data", "raw", "WA_Fn-UseC_-Telco-Customer-Churn.csv"),
)
