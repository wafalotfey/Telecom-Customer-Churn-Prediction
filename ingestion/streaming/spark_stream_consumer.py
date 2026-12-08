"""Spark Structured Streaming job: reads the `clients` and `cdr` Kafka topics,
validates/parses each message against the schemas in docs/schemas.md, and
writes the valid records out as the Bronze hand-off (Person 2 owns the real
Bronze/Silver/Gold pipeline downstream of this).

Run (needs a running Kafka broker reachable at KAFKA_BOOTSTRAP_SERVERS):
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        ingestion/streaming/spark_stream_consumer.py
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_CLIENTS = os.environ.get("TOPIC_CLIENTS", "clients")
TOPIC_CDR = os.environ.get("TOPIC_CDR", "cdr")
# Default matches the shared Bronze location the rest of the team (Person 2's
# lakehouse jobs, Person 3's ml scripts, Person 4's analytics) already reads
# from. Override with BRONZE_PATH/CHECKPOINT_PATH if needed locally.
BRONZE_PATH = os.environ.get("BRONZE_PATH", "lakehouse/data/bronze")
CHECKPOINT_PATH = os.environ.get("CHECKPOINT_PATH", "lakehouse/data/_checkpoints")

CLIENTS_SCHEMA = StructType(
    [
        StructField("client_id", StringType(), nullable=False),
        StructField("event_timestamp", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("record_version", IntegerType(), nullable=False),
        StructField("gender", StringType(), nullable=True),
        StructField("senior_citizen", IntegerType(), nullable=True),
        StructField("partner", StringType(), nullable=True),
        StructField("dependents", StringType(), nullable=True),
        StructField("tenure", IntegerType(), nullable=True),
        StructField("phone_service", StringType(), nullable=True),
        StructField("multiple_lines", StringType(), nullable=True),
        StructField("internet_service", StringType(), nullable=True),
        StructField("online_security", StringType(), nullable=True),
        StructField("online_backup", StringType(), nullable=True),
        StructField("device_protection", StringType(), nullable=True),
        StructField("tech_support", StringType(), nullable=True),
        StructField("streaming_tv", StringType(), nullable=True),
        StructField("streaming_movies", StringType(), nullable=True),
        StructField("contract", StringType(), nullable=True),
        StructField("paperless_billing", StringType(), nullable=True),
        StructField("payment_method", StringType(), nullable=True),
        StructField("monthly_charges", DoubleType(), nullable=True),
        StructField("total_charges", DoubleType(), nullable=True),
        StructField("churn", StringType(), nullable=True),
    ]
)

CDR_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("client_id", StringType(), nullable=False),
        StructField("event_timestamp", StringType(), nullable=False),
        StructField("call_type", StringType(), nullable=False),
        StructField("duration_seconds", IntegerType(), nullable=True),
        StructField("data_volume_mb", DoubleType(), nullable=True),
    ]
)


def _read_topic(spark: SparkSession, topic: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )


def _parse(raw_df, schema: StructType):
    """Parse the Kafka value column as JSON against `schema`. Rows that fail
    to match the schema come out with all-null fields; we drop them here
    instead of letting a bad message crash the pipeline (cahier des charges:
    'gérer les erreurs de schéma')."""
    parsed = raw_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    required_column = schema.fields[0].name
    return parsed.filter(col(required_column).isNotNull())


def main() -> None:
    spark = SparkSession.builder.appName("ingestion-structured-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    clients_df = _parse(_read_topic(spark, TOPIC_CLIENTS), CLIENTS_SCHEMA)
    cdr_df = _parse(_read_topic(spark, TOPIC_CDR), CDR_SCHEMA)

    clients_query = (
        clients_df.writeStream.format("parquet")
        .option("path", f"{BRONZE_PATH}/clients")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/clients")
        .outputMode("append")
        .start()
    )

    cdr_query = (
        cdr_df.writeStream.format("parquet")
        .option("path", f"{BRONZE_PATH}/cdr")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/cdr")
        .outputMode("append")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
