from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("etape1").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- Fiches clients (comme les messages du topic "clients") ---
clients = [
    ("7590-VHVEG", "2026-11-08T10:00:00Z", 1, "Month-to-month"),
    ("7590-VHVEG", "2026-11-09T10:00:00+00:00", 2, "One year"),
    ("5575-GNVDE", "2026-11-08T10:00:00Z", 1, "Month-to-month"),
]
df_clients = spark.createDataFrame(
    clients, ["client_id", "event_timestamp", "record_version", "contract"]
)

# --- Evenements CDR (comme les messages du topic "cdr") ---
cdr = [
    ("A1", "7590-VHVEG", "2026-11-08T10:05:00Z", "voice", 60),
    ("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120),
    ("A3", "7590-VHVEG", "2026-11-08T12:00:00Z", "sms", 0),
    ("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120),  # doublon !
]
df_cdr = spark.createDataFrame(
    cdr, ["event_id", "client_id", "event_timestamp", "call_type", "duration_seconds"]
)

df_clients.show(truncate=False)
df_cdr.show(truncate=False)