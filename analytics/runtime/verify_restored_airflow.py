"""Validate a restored SQLite database read-only, without a scheduler or socket."""
import json
import sqlite3

with sqlite3.connect("file:/snapshot/airflow.db?mode=ro", uri=True) as database:
    assert database.execute("PRAGMA integrity_check").fetchone() == ("ok",)
    paused = database.execute("SELECT is_paused FROM dag WHERE dag_id=?",
                              ("telecom_analytics_pipeline",)).fetchone()
    assert paused == (1,), "Restored DAG must remain paused"
    successful_runs = database.execute(
        "SELECT COUNT(*) FROM dag_run WHERE dag_id=? AND state='success'",
        ("telecom_analytics_pipeline",)).fetchone()[0]
    assert successful_runs >= 1
    active = database.execute(
        "SELECT COUNT(*) FROM task_instance WHERE dag_id=? AND state IN ('running','queued')",
        ("telecom_analytics_pipeline",)).fetchone()[0]
    assert active == 0
    print(json.dumps({"restored_airflow_integrity": "ok", "dag_paused": True,
                      "successful_runs_preserved": successful_runs, "active_tasks": active}))
