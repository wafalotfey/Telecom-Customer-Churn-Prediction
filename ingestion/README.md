# Person 1 — Ingestion

Telco dataset ingestion, simulated CDR generation, Kafka topics `clients` and `cdr`,
and a Spark Structured Streaming consumer.

See [`docs/data_dictionary.md`](docs/data_dictionary.md) for the Telco dataset and
[`docs/schemas.md`](docs/schemas.md) for the exact Kafka message contracts.

## Setup

```
python -m venv .venv
.venv\Scripts\activate
pip install -r ingestion\requirements.txt
```

Download the Kaggle "Telco Customer Churn" CSV and place it at:
```
ingestion/data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv
```

## Run unit tests (no Kafka needed)

```
cd ingestion
pytest -q
```

## Run against a live Kafka broker

### 1. Start Kafka

```
docker compose -f ingestion/local-kafka-compose.yml up -d
```

Exposes two listeners: `localhost:9092` (for scripts on your machine) and `kafka:29092`
(for other containers on the `ingestion_default` docker network, e.g. the Spark job below).

### 2. Publish data

From the `ingestion/` folder, with the venv active:

```
python -m src.producers.produce_clients --updates 20 --interval 1
python -m src.producers.produce_cdr --count 200 --rate 5
```

Sanity check:
```
python -m src.consumers.verify_consumer clients --max-messages 5
python -m src.consumers.verify_consumer cdr --max-messages 5
```

### 3. Run the Spark Structured Streaming job

**Do not run PySpark locally on Windows** — it needs `winutils.exe` (a native Hadoop
binary) that isn't installed, and the job fails with a `FileNotFoundException` about
`HADOOP_HOME`. Run it in a Linux container instead, on the same docker network as Kafka:

```
HOSTDIR=$(pwd -W)   # Git Bash: resolves to a real Windows path (repo root, not ingestion/)
MSYS2_ARG_CONV_EXCL="*" docker run --rm --name ingestion-spark-stream \
  --network ingestion_default \
  -v "${HOSTDIR}:/workspace" \
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
  -w /workspace \
  apache/spark:3.5.3-python3 \
  /opt/spark/bin/spark-submit \
    --conf spark.jars.ivy=/tmp/ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    ingestion/streaming/spark_stream_consumer.py
```

`MSYS2_ARG_CONV_EXCL="*"` and `$(pwd -W)` work around Git Bash silently rewriting
Unix-style paths into broken Windows paths when calling Docker — without them the
volume mount and `--conf` flags get corrupted. The whole repo root is mounted now
(not just `ingestion/`), because Bronze output lands in `lakehouse/data/bronze/` —
the shared location Person 2's lakehouse jobs, Person 3's ml scripts, and Person
4's analytics already read from. Output is gitignored (regenerated test output,
not something to commit). Verified working end-to-end: 7043 client records + CDR
events round-tripped Kafka -> Spark -> Bronze parquet with the correct schema.

Stop it with `docker stop ingestion-spark-stream` (it runs forever otherwise, like
any streaming job) and tear down Kafka with
`docker compose -f ingestion/local-kafka-compose.yml down` when done.

## Module layout

```
ingestion/
  data/raw/            Telco CSV (gitignored)
  docs/                data dictionary + Kafka schemas
  src/
    config.py           env-driven settings (bootstrap servers, topics, seed)
    telco_loader.py      load + clean Telco CSV -> clients seed messages
    cdr_simulator.py      reproducible CDR event generator
    client_updates.py     reproducible client account-change simulator
    producers/            Kafka producers (clients, cdr)
    consumers/             plain Kafka consumer for manual sanity checks
  streaming/
    spark_stream_consumer.py   Structured Streaming job, both topics -> Bronze parquet
  tests/                 pytest unit tests for the pure-Python logic
```

## Known data quality note

`TotalCharges` in the raw CSV is text and blank (whitespace) for 11 rows where
`tenure == 0` (new customers, not yet billed). `telco_loader.py` converts it to a
proper numeric column and fills those 11 rows with `0.0` before anything is published,
so every downstream consumer always sees a clean numeric `total_charges`.

## Limits

CDR events are synthetic (seeded RNG), not real network traffic — they do not model
real call patterns. See `docs/schemas.md`.
