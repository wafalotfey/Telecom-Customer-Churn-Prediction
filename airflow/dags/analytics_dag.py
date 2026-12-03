import os
import shlex
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_PATH = os.getenv(
    "TELECOM_PROJECT_PATH",
    "C:/Users/user/Desktop/Telecom-Customer-Churn-Prediction"
)

SPARK_IMAGE = "telecom-spark:3.5.3"

default_args = {
    "owner": "analytics",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def spark_command(script, postgres=False):
    env_option = "-e POSTGRES_PASSWORD" if postgres else ""

    return (
        f"docker run --rm "
        f"-v {shlex.quote(PROJECT_PATH + ':/workspace')} "
        f"-w /workspace "
        f"{env_option} "
        f"{SPARK_IMAGE} "
        f"/opt/spark/bin/spark-submit "
        f"/workspace/analytics/jobs/{script}"
    )


with DAG(
    dag_id="telecom_analytics_pipeline",
    description="Telecom Customer Churn Analytics Pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 2),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["telecom", "spark", "analytics", "churn"],
) as dag:

    validate_data = BashOperator(
        task_id="validate_data",
        bash_command=spark_command("validate_data.py"),
    )

    build_analytics = BashOperator(
        task_id="build_analytics",
        bash_command=spark_command("build_analytics.py"),
    )

    compute_kpis = BashOperator(
        task_id="compute_kpis",
        bash_command=spark_command("compute_kpis.py"),
    )

    export_to_postgres = BashOperator(
        task_id="export_to_postgres",
        bash_command=spark_command(
            "export_to_postgres.py",
            postgres=True
        ),
    )

    validate_data >> build_analytics >> compute_kpis >> export_to_postgres