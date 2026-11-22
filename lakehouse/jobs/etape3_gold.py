from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("etape3").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- Donnees de test (comme avant) ---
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

# --- SILVER (etape 2) ---
df_clients = df_clients.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
fenetre = Window.partitionBy("client_id").orderBy(
    F.col("record_version").desc(), F.col("event_timestamp").desc()
)
silver_clients = (
    df_clients.withColumn("rang", F.row_number().over(fenetre))
    .filter(F.col("rang") == 1).drop("rang")
)
silver_cdr = (
    df_cdr.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .dropDuplicates(["event_id"])
)

# --- GOLD ---
# On donne un nom aux tables pour pouvoir ecrire du SQL dessus
silver_clients.createOrReplaceTempView("silver_clients")
silver_cdr.createOrReplaceTempView("silver_cdr")

gold = spark.sql("""
    SELECT
        c.client_id,
        c.contract,
        COALESCE(u.nb_appels, 0)         AS nb_appels,
        COALESCE(u.duree_totale_s, 0)    AS duree_totale_s,
        u.duree_moyenne_s                AS duree_moyenne_s,
        COALESCE(u.nb_sms, 0)            AS nb_sms
    FROM silver_clients c
    LEFT JOIN (
        SELECT
            client_id,
            SUM(CASE WHEN call_type = 'voice' THEN 1 ELSE 0 END)                 AS nb_appels,
            SUM(CASE WHEN call_type = 'voice' THEN duration_seconds ELSE 0 END)  AS duree_totale_s,
            AVG(CASE WHEN call_type = 'voice' THEN duration_seconds END)         AS duree_moyenne_s,
            SUM(CASE WHEN call_type = 'sms' THEN 1 ELSE 0 END)                   AS nb_sms
        FROM silver_cdr
        GROUP BY client_id
    ) u ON c.client_id = u.client_id
""")

print("=== GOLD ===")
gold.orderBy("client_id").show(truncate=False)
print("Nombre de lignes :", gold.count(), "| clients distincts :", gold.select("client_id").distinct().count())