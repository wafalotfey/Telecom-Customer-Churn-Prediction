from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
GOLD = ROOT / "lakehouse" / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("Build Customer Analytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Load Gold tables
profiles = spark.read.parquet(
    str(GOLD / "usage_profiles")
)

scores = spark.read.parquet(
    str(GOLD / "churn_scores")
)

# 2. Register SQL views
profiles.createOrReplaceTempView("usage_profiles")
scores.createOrReplaceTempView("churn_scores")

# 3. Join tables using Spark SQL
analytics = spark.sql("""
    SELECT
        p.*,
        s.score_date,
        s.churn_probability,
        s.prediction
    FROM usage_profiles p
    INNER JOIN churn_scores s
        ON p.client_id = s.client_id
""")

# 4. Validate the result
total = analytics.count()
distinct = analytics.select("client_id").distinct().count()

assert total == profiles.count() == scores.count()
assert total == distinct

# 5. Save the analytics table
output = GOLD / "customer_analytics"

analytics.write.mode("overwrite").parquet(str(output))

# 6. Display results
print("\n===== CUSTOMER ANALYTICS =====")
print(f"Total rows: {total}")
print(f"Distinct clients: {distinct}")
print(f"Total columns: {len(analytics.columns)}")

analytics.select(
    "client_id",
    "contract",
    "monthly_charges",
    "churn",
    "churn_probability",
    "prediction"
).show(10, truncate=False)

print(f"Output saved to: {output}")
print("ANALYTICS TABLE CREATED SUCCESSFULLY")

spark.stop()