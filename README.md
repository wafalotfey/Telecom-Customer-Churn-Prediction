# Telecom Customer Churn Prediction

**Big Data • Machine Learning • Data Analytics**

Academic project — Master d’Excellence ADIA, Université Ibn Zohr.

## Overview

This project builds a modular data platform to identify telecom customers at risk of leaving, understand churn patterns and support customer retention decisions. It combines streaming ingestion, a medallion lakehouse, machine learning and business intelligence.

## Architecture

```mermaid
flowchart TD
 A[Telco customer CSV] --> C[Apache Kafka: clients]
 B[Synthetic CDR events] --> D[Apache Kafka: cdr]
 C --> E[Spark Structured Streaming]
 D --> E
 E --> F[Bronze: Parquet]
 F --> G[Silver: Apache Hudi]
 G --> H[Gold: usage_profiles]
 H --> I[Spark MLlib: LR and GBT]
 I --> J[Gold: churn_scores]
 H --> K[Spark SQL analytics]
 J --> K
 K --> L[PostgreSQL]
 L --> M[Apache Superset]
 N[Apache Airflow] -. Orchestrates analytics jobs .-> K
```

The diagram represents the intended data flow. The modules are implemented separately; full Docker integration and end-to-end validation remain in progress. The current lakehouse uses local data paths, not a verified shared MinIO/HDFS deployment.

## Modules and team

| Member | Responsibility | Documentation |
| --- | --- | --- |
| Soufiane Tidrarini | Kafka, CDR simulation, streaming ingestion | [Ingestion](ingestion/README.md) |
| Maryam Mahtaj | Bronze, Silver, Gold, Hudi and data quality | [Lakehouse](lakehouse/README.md) |
| Kamal Lotfy | Feature engineering, MLlib models and churn scoring | [Machine Learning](ml/README.md) |
| Wafa Lotfy | Spark SQL, KPIs, PostgreSQL, Airflow and Superset | [Analytics](analytics/README.md) · [Superset](superset/README.md) |

## Technology stack

| Layer | Technologies |
| --- | --- |
| Ingestion | Python, Apache Kafka, Spark Structured Streaming |
| Storage and processing | Apache Spark 3.5.3 (Analytics), Parquet, Apache Hudi |
| Machine learning | Spark MLlib, Logistic Regression, Gradient-Boosted Trees |
| Analytics | Spark SQL, PostgreSQL 16 |
| Orchestration | Apache Airflow 2.10.5 |
| Visualization | Apache Superset 4.1.2 |
| Deployment and collaboration | Docker, Docker Compose, Git, GitHub |

## Data and processing

The input is the Kaggle Telco Customer Churn dataset (7,043 customers), enriched with reproducible synthetic call detail records (CDRs). Kafka transports customer and usage events. Bronze stores raw Parquet records, Silver applies cleaning and Hudi upserts, and Gold aggregates usage into one profile per customer. ML produces a churn probability and binary prediction. Analytics joins profiles and scores by `client_id`, computes KPIs and exports six tables to PostgreSQL.

The Airflow DAG `telecom_analytics_pipeline` runs four sequential tasks: `validate_data` → `build_analytics` → `compute_kpis` → `export_to_postgres`. It runs daily when enabled and requires existing Gold profiles and scores; it does not yet orchestrate upstream ingestion or model training.

## Dashboard and reference results

The Superset dashboard contains 14 charts, including nine KPIs, comparisons by contract, internet service and tenure, a churn distribution and a ranked list of at-risk customers.

| Indicator | Reference value |
| --- | ---: |
| Total customers | 7,043 |
| Observed churned customers | 1,869 |
| Retained customers | 5,174 |
| Observed churn rate | 26.54% |
| Customers classified as churn | 2,809 |
| Predicted positive rate | 39.88% |
| At-risk customers | 1,285 |
| Monthly revenue at risk | 94,024.50 |
| Average monthly charges | 64.76 |

These are reference results on the project dataset, not a forecast validated on future customers. CDRs are synthetic; monetary units are not specified in the tables. The dashboard export contains configuration, not customer records.

## Getting started

Prerequisites: Git, Docker Desktop with Linux containers, a recent Docker Compose supporting `include`, Python and the input dataset.

```powershell
git clone https://github.com/wafalotfey/Telecom-Customer-Churn-Prediction.git
cd Telecom-Customer-Churn-Prediction
```

Access to the repository may be required. Follow the module documentation in pipeline order:

1. Download the Telco CSV and follow [Ingestion](ingestion/README.md).
2. Make the Bronze output available at the paths required by [Lakehouse](lakehouse/README.md), then generate Silver and Gold profiles.
3. Follow [Machine Learning](ml/README.md) to generate churn scores.
4. Follow the [Analytics installation guide](analytics/README.md) to configure local secrets, create external volumes on a fresh machine, build images, run the DAG and initialize Superset.
5. Open Airflow at http://localhost:8080 and Superset at http://localhost:8088.

The global Compose currently includes the Analytics stack. After creating and filling the local `.env.analytics` as described in the Analytics guide, validate it with:

```powershell
docker compose config --quiet
docker compose config --services
```

Do not start the global stack alongside existing standalone containers using the same names, ports or volumes. Complete the remaining Compose integrations and agree on shared paths, networks and dependencies before running the full platform.

## Repository structure

```text
ingestion/       Kafka producers, CDR simulation, streaming
lakehouse/       Bronze / Silver / Gold processing
ml/              Feature preparation, training and scoring
analytics/       Spark jobs, SQL, runtime and maintenance
airflow/         Analytics DAG
superset/        Dashboard export and provisioning scripts
docs/            Project documentation
infra/           Infrastructure resources
tests/           Shared tests
docker-compose.yml            Global integration entry point
docker-compose.analytics.yml  Analytics services
.env.analytics.example        Local configuration template
```

## Integration status and limitations

- Analytics stack: locally tested, including four DAG tasks, six PostgreSQL tables and dashboard queries; restoration and dashboard import were reported successful.
- Global Compose: Analytics included; Ingestion, Lakehouse and ML integration pending.
- Shared storage paths, network configuration and complete pipeline execution still require collective validation.
- Synthetic CDRs and the reference dataset limit conclusions about real-world predictive performance.
- The local Airflow Docker socket and SQLite setup are intended for a trusted development workstation, not production.

## Collaboration and security

Develop on separate branches, submit pull requests and review changes before merging into `main`. Keep credentials, raw data, generated models, logs and backups outside Git. Use the supplied environment template, preserve active volumes and avoid destructive Docker cleanup commands.

See [project roadmap](docs/roadmap.md) for the original work plan.
