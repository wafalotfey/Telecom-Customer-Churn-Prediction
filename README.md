# Telecom Customer Churn Prediction

End-to-end Big Data and Machine Learning platform for telecom customer churn prediction.

## Pipeline
Kafka (`clients`, `cdr`) → Spark Structured Streaming → Bronze (MinIO/HDFS) → Silver (Hudi) → Gold (Spark SQL) → Spark MLlib → Superset. Airflow orchestrates daily processing.

## Responsibilities
- Person 1: CDR simulation, Kafka, ingestion and streaming (`ingestion/`).
- Person 2: Bronze/Silver/Gold, Hudi, Spark cleaning and quality (`lakehouse/`).
- Person 3: MLlib modeling, evaluation and churn scores (`ml/`).
- Person 4: Spark SQL analytics, KPIs, Airflow and Superset (`analytics/`, `airflow/`, `superset/`).

Each member prepares their own technical report section and presentation slides. Docker Compose, integration and final tests are shared.

## Status
**Initial scaffold only:** the complete platform is not yet implemented. See `docs/roadmap.md` for the work plan. `docker-compose.yml` is currently a placeholder.

## Git workflow
Develop on separate branches, open pull requests, and merge reviewed changes into `main`.
