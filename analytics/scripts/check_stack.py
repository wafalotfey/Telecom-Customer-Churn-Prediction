"""Read-only Compose validation. --preflight refuses active migration conflicts.

--example uses temporary non-secret values in memory; never prints resolved env.
Run from any directory; relative paths are resolved against the repository root.
"""
import argparse
import hmac
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def docker(*args, env=None):
    result = subprocess.run(["docker", *args], cwd=ROOT, env=env,
                            capture_output=True, text=True)
    if result.returncode:
        # Avoid resolved Compose content or environment values in diagnostic output.
        raise RuntimeError(f"Docker command failed: {' '.join(args[:3])} (exit {result.returncode})")
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--example", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--audit-existing", action="store_true",
                        help="Compare migration secrets and volumes with the running containers without printing them")
    parser.add_argument("--env-file", default=".env.analytics")
    args = parser.parse_args()
    if args.example and (args.preflight or args.audit_existing):
        parser.error("Migration checks require real environment values, not --example")
    env = dict(os.environ)
    if args.example:
        env.update(POSTGRES_PASSWORD="configuration-check-only",
                   SUPERSET_SECRET_KEY="configuration-check-only-0123456789",
                   AIRFLOW_WEBSERVER_SECRET_KEY="configuration-check-only-airflow",
                   TELECOM_PROJECT_PATH=ROOT.as_posix())
    env_file = ".env.analytics.example" if args.example else args.env_file
    compose = ["compose", "--env-file", env_file, "-f", "docker-compose.analytics.yml"]
    docker(*compose, "config", "--quiet", env=env)
    config = json.loads(docker(*compose, "config", "--format", "json", env=env))
    services = config["services"]
    assert set(services) == {"postgres", "spark-image", "airflow-init", "airflow", "superset-init", "superset"}
    for name, image in {"postgres": "postgres:16", "spark-image": "telecom-spark:3.5.3",
                        "airflow": "telecom-airflow:2.10.5", "superset": "telecom-superset:4.1.2"}.items():
        assert services[name]["image"] == image
    for volume in config["volumes"].values():
        assert volume["external"] is True
    assert services["spark-image"]["build"]["dockerfile"] == "Dockerfile.analytics"
    assert services["airflow"]["build"]["dockerfile"] == "Dockerfile.airflow"
    assert services["superset"]["build"]["dockerfile"] == "Dockerfile.superset"
    assert services["spark-image"]["image"] == "telecom-spark:3.5.3"
    assert services["airflow"]["environment"]["AIRFLOW__CORE__EXECUTOR"] == "SequentialExecutor"
    assert services["airflow"]["environment"]["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == "sqlite:////opt/airflow/airflow.db"
    pg = services["postgres"]
    assert pg["environment"]["POSTGRES_DB"] == "telecom_analytics"
    assert pg["environment"]["POSTGRES_USER"] == "telecom"
    assert any(p["target"] == 5432 and str(p["published"]) == "5433" for p in pg["ports"])
    assert services["airflow"]["depends_on"]["spark-image"]["condition"] == "service_completed_successfully"
    assert services["superset"]["depends_on"]["superset-init"]["condition"] == "service_completed_successfully"
    for name in ("airflow", "superset"):
        assert services[name]["ports"][0]["host_ip"] == "127.0.0.1"
    print("PASS: Compose syntax, versions, Dockerfiles, dependencies, ports and external volumes")
    if args.audit_existing:
        names = {"postgres": "telecom-postgres", "airflow": "telecom-airflow", "superset": "telecom-superset"}
        current = {d["Name"].lstrip("/"): d for d in json.loads(docker("inspect", *names.values()))}
        for service, container, key in [("postgres", "telecom-postgres", "POSTGRES_PASSWORD"),
                                        ("superset", "telecom-superset", "SUPERSET_SECRET_KEY")]:
            actual = dict(item.split("=", 1) for item in current[container]["Config"]["Env"])
            if not hmac.compare_digest(services[service]["environment"][key].encode(), actual.get(key, "").encode()):
                raise RuntimeError(f"Migration {service} credential does not match the current container")
        code = "from airflow.configuration import conf; import json; print(json.dumps(conf.get('webserver','secret_key')))"
        web_key = json.loads(docker("exec", "telecom-airflow", "python", "-c", code).strip().splitlines()[-1])
        if not hmac.compare_digest(services["airflow"]["environment"]["AIRFLOW__WEBSERVER__SECRET_KEY"].encode(), web_key.encode()):
            raise RuntimeError("Migration Airflow web key does not match the current configuration")
        for service, container in names.items():
            expected = {config["volumes"][v["source"]]["name"] for v in services[service]["volumes"] if v["type"] == "volume"}
            actual = {m["Name"] for m in current[container]["Mounts"] if m["Type"] == "volume"}
            if actual != expected:
                raise RuntimeError(f"Migration {service} volume mapping differs from the current container")
        print("PASS: existing PostgreSQL/Superset credentials, Airflow web key and all three volume mappings match (values hidden)")
    if args.preflight:
        path = services["airflow"]["environment"]["TELECOM_PROJECT_PATH"]
        assert Path(path).resolve() == ROOT, "TELECOM_PROJECT_PATH must refer to this host checkout"
        info = json.loads(docker("info", "--format", "{{json .}}"))
        if "docker desktop" not in info.get("OperatingSystem", "").lower():
            raise RuntimeError("This unchanged DAG/exporter configuration requires Docker Desktop; native Linux needs a separate adaptation")
        volumes = {v["name"] for v in config["volumes"].values()}
        present = set(docker("volume", "ls", "--format", "{{.Name}}").splitlines())
        if not volumes <= present:
            raise RuntimeError("Create the configured external volumes explicitly before startup")
        ids = docker("ps", "-q").splitlines()
        active = json.loads(docker("inspect", *ids)) if ids else []
        conflicts = [d["Name"].lstrip("/") for d in active if any(
            m.get("Name") in volumes for m in d.get("Mounts", []))]
        existing_names = set(docker("ps", "-a", "--format", "{{.Names}}").splitlines())
        reserved = {services[n]["container_name"] for n in ("postgres", "airflow", "superset")}
        if conflicts or reserved & existing_names:
            raise RuntimeError("Migration not ready: active volume users or reserved container names exist; follow the approved stop/rename plan")
        print("PASS: Docker Desktop, host checkout, external volumes and migration conflicts")


if __name__ == "__main__":
    main()
