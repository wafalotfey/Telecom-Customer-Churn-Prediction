from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("etape2").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- Les memes donnees de test qu'a l'etape 1 ---
clients = [
    ("7590-VHVEG", "2026-11-08T10:00:00Z", 1, "Month-to-month"),
    ("7590-VHVEG", "2026-11-09T10:00:00+00:00", 2, "One year"),
    ("5575-GNVDE", "2026-11-08T10:00:00Z", 1, "Month-to-month"),
]
df_clients = spark.createDataFrame(
    clients, ["client_id", "event_timestamp", "record_version", "contract"]
)

cdr = [
    ("A1", "7590-VHVEG", "2026-11-08T10:05:00Z", "voice", 60),
    ("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120),
    ("A3", "7590-VHVEG", "2026-11-08T12:00:00Z", "sms", 0),
    ("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120),
]
df_cdr = spark.createDataFrame(
    cdr, ["event_id", "client_id", "event_timestamp", "call_type", "duration_seconds"]
)

# --- SILVER CLIENTS : garder la version la plus recente de chaque client ---
# 1) transformer le texte de la date en vraie date
df_clients = df_clients.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))

# 2) pour chaque client, classer les fiches de la plus recente a la plus ancienne
fenetre = Window.partitionBy("client_id").orderBy(
    F.col("record_version").desc(), F.col("event_timestamp").desc()
)
silver_clients = (
    df_clients
    .withColumn("rang", F.row_number().over(fenetre))
    .filter(F.col("rang") == 1)   # 3) garder seulement la fiche numero 1
    .drop("rang")
)

# --- SILVER CDR : supprimer les doublons avec event_id ---
silver_cdr = (
    df_cdr
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .dropDuplicates(["event_id"])
)

print("=== SILVER CLIENTS ===")
silver_clients.show(truncate=False)
print("=== SILVER CDR ===")
silver_cdr.orderBy("event_id").show(truncate=False)