
from datetime import datetime, timedelta
import os
import shlex

from airflow import DAG
from airflow.operators.bash import BashOperator


# ==========================================================
# 1. CONFIGURATION
# ==========================================================

PROJECT_PATH = os.environ.get(
    "TELECOM_PROJECT_PATH",
    "/workspace"
)

SPARK_IMAGE = "telecom-spark:3.5.3"

DEFAULT_ARGS = {
    "owner": "telecom",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# ==========================================================
# 2. SPARK ANALYTICS COMMAND
# ==========================================================

def spark_command(script, postgres=False):

    project_mount = shlex.quote(
        f"{PROJECT_PATH}:/workspace"
    )

    postgres_options = (
        "--network container:telecom-postgres "
        "-e POSTGRES_PASSWORD"
        if postgres else ""
    )

    return f"""
        set -e

        docker run --rm \
            -v {project_mount} \
            -w /workspace \
            {postgres_options} \
            {SPARK_IMAGE} \
            /opt/spark/bin/spark-submit \
            /workspace/analytics/jobs/{script}
    """


# ==========================================================
# 3. GLOBAL DAG
# ==========================================================

with DAG(
    dag_id="telecom_global_pipeline",
    description=(
        "End-to-end Telecom Churn Pipeline "
        "with pretrained ML model"
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 16),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=[
        "telecom",
        "big-data",
        "machine-learning",
        "analytics",
        "superset",
    ],
) as dag:

    # ======================================================
    # MODULE 1 : INGESTION
    # ======================================================

    # Task 01 : Check project

    check_project = BashOperator(
        task_id="check_project",
        bash_command="""
            set -e

            echo "Checking project structure..."

            test -d /workspace/ingestion
            test -d /workspace/lakehouse
            test -d /workspace/ml
            test -d /workspace/analytics

            test -f /workspace/ingestion/data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv

            echo "Project structure OK."
        """,
    )

    # Task 02 : Start Kafka

    start_kafka = BashOperator(
        task_id="start_kafka",
        bash_command="""
            set -e

            docker start telecom-kafka

            for i in $(seq 1 36); do

                STATUS=$(docker inspect \
                    --format='{{.State.Health.Status}}' \
                    telecom-kafka)

                if [ "$STATUS" = "healthy" ]; then
                    echo "Kafka is healthy."
                    exit 0
                fi

                echo "Waiting for Kafka..."
                sleep 5

            done

            echo "ERROR: Kafka is not healthy."
            exit 1
        """,
    )

    # Task 03 : Start Spark Streaming

    start_streaming = BashOperator(
        task_id="start_streaming",
        bash_command="""
            set -e

            docker start telecom-ingestion-stream

            echo "Spark Streaming started."
        """,
    )

    # Task 04 : Produce client data

    produce_clients = BashOperator(
        task_id="produce_clients",
        bash_command="""
            set -e

            docker start -a telecom-produce-clients
        """,
        retries=0,
    )

    # Task 05 : Produce CDR data

    produce_cdr = BashOperator(
        task_id="produce_cdr",
        bash_command="""
            set -e

            docker start -a telecom-produce-cdr
        """,
        retries=0,
    )

    # Task 06 : Validate Bronze data

    validate_bronze = BashOperator(
        task_id="validate_bronze",
        bash_command="""
            set -e

            python /workspace/airflow/scripts/validate_bronze.py
        """,
        execution_timeout=timedelta(minutes=15),
    )

    # Task 07 : Stop Spark Streaming

    stop_streaming = BashOperator(
        task_id="stop_streaming",
        bash_command="""
            set -e

            docker stop -t 60 telecom-ingestion-stream

            echo "Spark Streaming stopped."
        """,
        trigger_rule="all_done",
    )


    # ======================================================
    # MODULE 2 : LAKEHOUSE
    # ======================================================

    # Task 08 : Build Silver

    build_silver = BashOperator(
        task_id="build_silver",
        bash_command="""
            set -e

            docker start -a telecom-lakehouse-silver
        """,
    )

    # Task 09 : Build Gold

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command="""
            set -e

            docker start -a telecom-lakehouse-gold
        """,
    )

    # Task 10 : Validate Lakehouse

    validate_lakehouse = BashOperator(
        task_id="validate_lakehouse",
        bash_command="""
            set -e

            docker start -a telecom-lakehouse-tests
        """,
    )


    # ======================================================
    # MODULE 3 : MACHINE LEARNING
    # USE PRETRAINED BEST MODEL
    # ======================================================

    # Task 11 : Validate existing best model
    # Replaces train_model

    validate_model = BashOperator(
        task_id="validate_model",
        bash_command="""
            set -e

            MODEL_PATH="/workspace/artifacts/models/best"

            echo "====================================="
            echo "VALIDATING PRETRAINED ML MODEL"
            echo "====================================="

            if [ ! -d "$MODEL_PATH" ]; then
                echo "ERROR: Best model not found."
                exit 1
            fi

            if [ ! -d "$MODEL_PATH/metadata" ]; then
                echo "ERROR: Model metadata missing."
                exit 1
            fi

            if [ ! -d "$MODEL_PATH/stages" ]; then
                echo "ERROR: Model stages missing."
                exit 1
            fi

            if ! find "$MODEL_PATH/metadata" \
                -type f -name 'part-*' \
                -print -quit | grep -q .; then

                echo "ERROR: Model metadata is empty."
                exit 1
            fi

            if ! find "$MODEL_PATH/stages" \
                -type f -name 'part-*' \
                -print -quit | grep -q .; then

                echo "ERROR: Model stages are empty."
                exit 1
            fi

            echo "Model path: $MODEL_PATH"
            echo "Pretrained model structure validated."
            echo "No retraining required for this run."
            echo "Ready for scoring."
        """,
    )

    # Task 12 : Score customers

    score_customers = BashOperator(
        task_id="score_customers",
        bash_command="""
            set -e

            echo "Starting customer scoring..."

            docker start -a telecom-ml-score

            echo "Customer scoring completed."
        """,
    )


    # ======================================================
    # MODULE 4 : ANALYTICS AND BUSINESS INTELLIGENCE
    # ======================================================

    # Task 13 : Validate Gold and ML data

    validate_data = BashOperator(
        task_id="validate_data",
        bash_command=spark_command(
            "validate_data.py"
        ),
    )

    # Task 14 : Build customer analytics

    build_analytics = BashOperator(
        task_id="build_analytics",
        bash_command=spark_command(
            "build_analytics.py"
        ),
    )

    # Task 15 : Compute KPIs

    compute_kpis = BashOperator(
        task_id="compute_kpis",
        bash_command=spark_command(
            "compute_kpis.py"
        ),
    )

    # Task 16 : Export to PostgreSQL

    export_to_postgres = BashOperator(
        task_id="export_to_postgres",
        bash_command=spark_command(
            "export_to_postgres.py",
            postgres=True
        ),
    )

   
    # Task 17 : Start and check Superset

    check_superset = BashOperator(
        task_id="check_superset",
        bash_command="""
            set -e

            docker start telecom-superset

            for i in $(seq 1 36); do

                STATUS=$(docker inspect \
                    --format='{% raw %}{{.State.Health.Status}}{% endraw %}' \
                    telecom-superset)

                if [ "$STATUS" = "healthy" ]; then

                    echo "====================================="
                    echo "GLOBAL PIPELINE COMPLETED"
                    echo "Superset is healthy."
                    echo "Dashboard: http://localhost:8088"
                    echo "====================================="

                    exit 0
                fi

                echo "Waiting for Superset..."
                sleep 5

            done

            echo "ERROR: Superset is not healthy."
            exit 1
        """,
    )


    # ======================================================
    # 4. PIPELINE DEPENDENCIES
    # ======================================================

    # Ingestion

    check_project >> start_kafka >> start_streaming

    start_streaming >> [
        produce_clients,
        produce_cdr
    ]

    [
        produce_clients,
        produce_cdr
    ] >> validate_bronze

    validate_bronze >> stop_streaming


    # Lakehouse

    [
        validate_bronze,
        stop_streaming
    ] >> build_silver

    build_silver >> build_gold >> validate_lakehouse


    # Machine Learning
    # No daily retraining

    validate_lakehouse >> validate_model >> score_customers


    # Analytics and Business Intelligence

    score_customers >> validate_data >> build_analytics

    build_analytics >> compute_kpis >> export_to_postgres

    export_to_postgres >> check_superset
