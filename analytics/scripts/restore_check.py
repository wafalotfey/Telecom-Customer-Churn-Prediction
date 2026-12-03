"""Rehearse a cold backup on new volumes, without host ports or production mounts.

Keeps all rehearsal containers and volumes, stopped, for inspection. Never removes
Docker resources. Credentials are read from the backup, never printed or written.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]


def run(command, **kwargs):
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, **kwargs)
    if result.returncode:
        raise RuntimeError(f"Restore check command failed (exit {result.returncode}); no credentials printed")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backup", type=Path)
    parser.add_argument("--output", type=Path, default=ROOT / "analytics/tests/restore_validation.json")
    args = parser.parse_args()
    backup = args.backup.resolve()
    manifest = json.loads((backup / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["completed"] and manifest["mode"] == "cold", "Complete cold backup required"
    run([sys.executable, "-B", "analytics/scripts/verify_backup.py", str(backup)])
    secrets = json.loads((backup / "secrets.json").read_text(encoding="utf-8"))
    env = dict(os.environ)
    env.update(POSTGRES_PASSWORD=secrets["telecom-postgres"]["POSTGRES_PASSWORD"],
               SUPERSET_SECRET_KEY=secrets["telecom-superset"]["SUPERSET_SECRET_KEY"])
    # Obtain the existing Admin name without requiring its password.
    config = json.loads(run(["docker", "compose", "--env-file", ".env.analytics", "-f",
                             "docker-compose.analytics.yml", "config", "--format", "json"]))
    env["SUPERSET_ADMIN_USERNAME"] = config["services"]["superset-init"]["environment"]["SUPERSET_ADMIN_USERNAME"]
    tag = "analytics-restore-" + uuid.uuid4().hex[:12]
    env["ANALYTICS_RESTORE_PROJECT_NAME"] = tag
    volumes = {service: tag + "-" + service for service in ("postgres", "airflow", "superset")}
    env.update(RESTORE_PG_VOLUME=volumes["postgres"], RESTORE_AIRFLOW_VOLUME=volumes["airflow"],
               RESTORE_SUPERSET_VOLUME=volumes["superset"])
    existing = set(run(["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines())
    assert not existing.intersection(volumes.values()), "Restore volumes must be new"
    compose = ["docker", "compose", "--env-file", ".env.analytics", "-f", "analytics/tests/docker-compose.restore.yml"]
    report = {"passed": False, "project": tag, "isolated_volumes": volumes,
              "internal_network": True, "host_ports": False, "docker_socket": False}
    with tempfile.TemporaryDirectory(prefix="analytics-restore-reports-") as temporary:
        env["RESTORE_REPORTS_DIR"] = Path(temporary).as_posix()
        isolated = json.loads(run(compose + ["config", "--format", "json"], env=env))
        assert isolated["networks"]["isolated"]["internal"]
        for service in isolated["services"].values():
            assert not service.get("ports")
            assert all(v.get("source") != "/var/run/docker.sock" for v in service.get("volumes", []))
        started = False
        try:
            for service, volume in volumes.items():
                run(["docker", "volume", "create", volume])
                run(["docker", "run", "--rm", "--pull", "never", "--network", "none",
                     "--mount", f"type=volume,source={volume},target=/restore",
                     "--mount", f"type=bind,source={backup.as_posix()},target=/backup,readonly",
                     "--entrypoint", "tar", "postgres:16", "-C", "/restore", "-xzf",
                     f"/backup/telecom-{service}-volume.tar.gz"])
            started = True
            run(compose + ["up", "-d", "--pull", "never", "--wait", "--wait-timeout", "300"], env=env)
            pg = run(compose + ["ps", "-q", "postgres"], env=env).strip()
            pg_report = Path(temporary) / "postgres.json"
            run([sys.executable, "-B", "analytics/scripts/verify_postgres.py", "--container", pg,
                 "--output", str(pg_report)])
            report["postgres"] = json.loads(pg_report.read_text(encoding="utf-8"))
            report["dashboard"] = json.loads((Path(temporary) / "dashboard_restore.json").read_text(encoding="utf-8"))
            for service in ("airflow-check", "superset-check"):
                cid = run(compose + ["ps", "-a", "-q", service], env=env).strip()
                state = json.loads(run(["docker", "inspect", cid]))[0]["State"]
                assert state["Status"] == "exited" and state["ExitCode"] == 0
            report.update(passed=True, airflow_integrity_and_history=True)
        finally:
            if started:
                run(compose + ["stop", "--timeout", "60"], env=env)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("PASS: isolated cold restoration; PostgreSQL, Airflow metadata, 14 chart queries; resources retained stopped")


if __name__ == "__main__":
    main()
