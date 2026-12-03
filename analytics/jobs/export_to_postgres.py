import os
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
GOLD_PATH = ROOT / "lakehouse" / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("ExportAnalyticsToPostgreSQL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

JDBC_URL = "jdbc:postgresql://host.docker.internal:5433/telecom_analytics"

TABLES = [
    "customer_analytics",
    "global_kpis",
    "churn_by_contract",
    "churn_by_internet_service",
    "churn_by_tenure",
    "at_risk_customers"
]

for table in TABLES:

    print(f"Exporting {table}...")

    df = spark.read.parquet(str(GOLD_PATH / table))

    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", "telecom")
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )

    print(f"{table}: {df.count()} rows exported")

print("ALL TABLES EXPORTED SUCCESSFULLY")

spark.stop()