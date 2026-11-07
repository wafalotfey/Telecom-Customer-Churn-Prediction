# Implementation roadmap

1. Agree data contracts: client ID, event timestamp, CDR schema, churn label and Gold columns.
2. Person 1 builds Kafka ingestion and streaming with test messages.
3. Person 2 implements Bronze/Silver/Gold and quality checks.
4. Person 3 develops MLlib pipeline and score schema using agreed data contracts.
5. Person 4 develops KPI SQL, Airflow DAG and Superset dashboards with test fixtures.
6. Integrate services, validate lineage, leakage prevention, and reproducible startup.
7. Each member writes their own report section and slides; assemble and rehearse together.

## Shared data contracts (proposed, to validate)
- Customer key: `client_id`
- CDR event time: `event_timestamp`
- Scoring output: `client_id`, `score_date`, `churn_probability`, `prediction`

## Git workflow
Use `main` for integration and separate `person-1-ingestion`, `person-2-lakehouse`, `person-3-ml`, and `person-4-analytics` branches. Open pull requests and review changes before merging.
