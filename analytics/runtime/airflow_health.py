"""Fail healthcheck if metadata or the scheduler's heartbeat is unhealthy."""
import json
import urllib.request

with urllib.request.urlopen("http://127.0.0.1:8080/health", timeout=5) as response:
    status = json.load(response)
assert status["metadatabase"]["status"] == "healthy", "Airflow metadata is unhealthy"
assert status["scheduler"]["status"] == "healthy", "Airflow scheduler is unhealthy"
