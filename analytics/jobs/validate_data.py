# VALIDER LES DONNES PRIS PAR LES AUTRES 
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
GOLD = ROOT / "lakehouse" / "data" / "gold"

spark = (
    SparkSession.builder
    .appName("Analytics - Data Validation")
    .master("local[*]")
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

# 2. Validate both tables
def validate_table(df, name):
    total = df.count()
    distinct = df.select("client_id").distinct().count()
    null_ids = df.filter(F.col("client_id").isNull()).count()

    print(f"\n===== {name} =====")
    print(f"Total rows: {total}")
    print(f"Distinct clients: {distinct}")
    print(f"Duplicate rows: {total - distinct}")
    print(f"Null client IDs: {null_ids}")

    assert total > 0, "Empty table"
    assert total == distinct, "Duplicate clients"
    assert null_ids == 0, "Null client IDs"

validate_table(profiles, "USAGE PROFILES")
validate_table(scores, "CHURN SCORES")

# 3. Validate probabilities
invalid_scores = scores.filter(
    F.col("churn_probability").isNull()
    | F.isnan("churn_probability")
    | (F.col("churn_probability") < 0)
    | (F.col("churn_probability") > 1)
).count()

print(f"\nInvalid probabilities: {invalid_scores}")
assert invalid_scores == 0

# 4. Check matching clients
missing_scores = profiles.join(
    scores, "client_id", "left_anti"
).count()

unknown_clients = scores.join(
    profiles, "client_id", "left_anti"
).count()

print(f"Clients without scores: {missing_scores}")
print(f"Unknown scored clients: {unknown_clients}")

assert missing_scores == 0
assert unknown_clients == 0

# 5. Display schemas
profiles.printSchema()
scores.printSchema()

print("\nALL VALIDATION CHECKS PASSED")

spark.stop()