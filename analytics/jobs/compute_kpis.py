from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
GOLD = ROOT / "lakehouse" / "data" / "gold"
SQL_DIR = ROOT / "analytics" / "sql"

spark = (
    SparkSession.builder
    .appName("Telecom - Business KPIs")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Load analytics table
df = spark.read.parquet(
    str(GOLD / "customer_analytics")
)

df.createOrReplaceTempView("customer_analytics")

# 2. Execute all SQL files
for sql_file in sorted(SQL_DIR.glob("*.sql")):

    table_name = sql_file.stem

    print(f"\n===== {table_name.upper()} =====")

    query = sql_file.read_text(encoding="utf-8")

    result = spark.sql(query)

    result.show(truncate=False, vertical=True)

    output = GOLD / table_name

    result.write.mode("overwrite").parquet(str(output))

    print(f"Output saved to: {output}")

print("\nALL KPIs COMPUTED SUCCESSFULLY")

spark.stop()