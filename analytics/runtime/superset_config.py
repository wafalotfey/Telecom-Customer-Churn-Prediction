"""Preserve Superset 4.1's existing SQLite location and environment-only key."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:///" + os.path.join(
    os.environ.get("SUPERSET_HOME", "/app/superset_home"), "superset.db"
)
