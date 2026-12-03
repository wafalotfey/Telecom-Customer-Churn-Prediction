"""Back up the current Analytics stack without stopping or modifying its data.

Default: pg_dump plus online-consistent SQLite snapshots and Airflow config.
--cold: full archives of all three volumes; refuses any running volume user.
Secrets and customer data are saved ONLY under the ignored analytics/backups/.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[2]
BACKUPS = ROOT / "analytics" / "backups"
CONTAINERS = ["telecom-postgres", "telecom-superset", "telecom-airflow"]


def run(args, **kwargs):
    if not kwargs.get("capture_output"):
        kwargs.setdefault("stderr", subprocess.PIPE)
    return subprocess.run(["docker", *args], check=True, **kwargs)


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cold", action="store_true")
    parser.add_argument("--include-workspace", action="store_true",
                        help="Also archive Gold, Airflow bind mounts and Analytics deployment sources")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    destination = (args.output_dir or BACKUPS / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")).resolve()
    if not destination.is_relative_to(BACKUPS.resolve()) or destination == BACKUPS.resolve():
        raise RuntimeError("Choose a new subdirectory under the ignored analytics/backups/")
    if destination.exists():
        raise RuntimeError("Backup destination already exists; refusing to overwrite")
    inspections = json.loads(run(["inspect", *CONTAINERS], capture_output=True, text=True).stdout)
    mounts = {d["Name"].lstrip("/"): [m for m in d["Mounts"] if m["Type"] == "volume"] for d in inspections}
    if any(len(items) != 1 for items in mounts.values()):
        raise RuntimeError("Unexpected volume layout: review before backup")
    if args.cold:
        expected = {m["Name"] for items in mounts.values() for m in items}
        active_ids = run(["ps", "-q"], capture_output=True, text=True).stdout.splitlines()
        active = json.loads(run(["inspect", *active_ids], capture_output=True, text=True).stdout) if active_ids else []
        if any(m.get("Name") in expected for d in active for m in d["Mounts"]):
            raise RuntimeError("Cold backup requires ALL containers using these volumes to be stopped")
    destination.mkdir(parents=True, mode=0o700)
    try:
        credentials = {}
        for d in inspections:
            env = dict(s.split("=", 1) for s in d["Config"]["Env"])
            credentials[d["Name"].lstrip("/")] = {k: env[k] for k in
                ("POSTGRES_PASSWORD", "SUPERSET_SECRET_KEY", "AIRFLOW__WEBSERVER__SECRET_KEY") if k in env}
        (destination / "secrets.json").write_text(json.dumps(credentials, indent=2), encoding="utf-8")
        if (ROOT / ".env.analytics").exists():
            shutil.copyfile(ROOT / ".env.analytics", destination / ".env.analytics")
        if args.cold:
            for container, items in mounts.items():
                volume = items[0]["Name"]
                with (destination / f"{container}-volume.tar.gz").open("wb") as stream:
                    run(["run", "--rm", "--pull", "never", "--network", "none",
                         "-v", f"{volume}:/source:ro", "--entrypoint", "tar", "postgres:16",
                         "-C", "/source", "-czf", "-", "."], stdout=stream)
        else:
            with (destination / "telecom_analytics.dump").open("wb") as stream:
                run(["exec", "telecom-postgres", "pg_dump", "-U", "telecom", "-d", "telecom_analytics", "-Fc"], stdout=stream)
            for container, source in [("telecom-superset", "/app/superset_home/superset.db"),
                                      ("telecom-airflow", "/opt/airflow/airflow.db")]:
                temporary = "/tmp/telecom-backup-" + uuid.uuid4().hex + ".db"
                code = ("import sqlite3,sys; s=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True); "
                        "t=sqlite3.connect(sys.argv[2]); s.backup(t); t.close(); s.close()")
                run(["exec", container, "python", "-c", code, source, temporary], stdout=subprocess.DEVNULL)
                try:
                    run(["cp", f"{container}:{temporary}", str(destination / f"{container}.db")], stdout=subprocess.DEVNULL)
                finally:
                    run(["exec", container, "python", "-c", "import pathlib,sys; pathlib.Path(sys.argv[1]).unlink()", temporary], stdout=subprocess.DEVNULL)
            run(["cp", "telecom-airflow:/opt/airflow/airflow.cfg", str(destination / "airflow.cfg")], stdout=subprocess.DEVNULL)
        shutil.copyfile(ROOT / "superset/exports/telecom_customer_churn_analytics.zip", destination / "dashboard.zip")
        if args.include_workspace:
            sources = ["lakehouse/data/gold", "airflow/dags", "airflow/plugins", "airflow/logs",
                       "analytics/jobs", "analytics/sql", "analytics/runtime", "analytics/scripts",
                       "docker-compose.analytics.yml", "Dockerfile.analytics", "Dockerfile.airflow",
                       "Dockerfile.superset"]
            # Airflow creates Linux symlinks in Windows bind mounts. Python's
            # Windows tarfile can misidentify these as directories (WinError 1920).
            # GNU tar in a Linux helper preserves links without following them.
            sources = [relative for relative in sources if (ROOT / relative).exists()]
            with (destination / "workspace.tar.gz").open("wb") as stream:
                run(["run", "--rm", "--pull", "never", "--network", "none",
                     "--mount", f"type=bind,source={ROOT.as_posix()},target=/workspace,readonly",
                     "--entrypoint", "tar", "postgres:16", "-C", "/workspace", "-czf", "-",
                     *sources], stdout=stream)
        manifest = {"mode": "cold" if args.cold else "online", "completed": True,
                    "container_ids": {d["Name"].lstrip("/"): d["Id"] for d in inspections},
                    "volumes": {c: items[0]["Name"] for c, items in mounts.items()},
                    "sha256": {p.name: checksum(p)
                               for p in destination.iterdir() if p.is_file()}}
        (destination / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        for path in destination.iterdir():
            os.chmod(path, 0o600)
        print("Backup completed under analytics/backups/; manifest contains SHA-256 checksums. No secrets printed.")
    except Exception:
        print("Backup incomplete: retain files for diagnosis; do not migrate using this backup.")
        raise


if __name__ == "__main__":
    main()
