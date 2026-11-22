import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("etape6_gold").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Chemins COMPLETS (Hudi n'accepte pas les chemins courts)
SILVER_CLIENTS = os.path.abspath("lakehouse/data/silver/clients")
SILVER_CDR = os.path.abspath("lakehouse/data/silver/cdr")
GOLD_PATH = os.path.abspath("lakehouse/data/gold/usage_profiles")

# --- 1) LIRE les tables Silver Hudi ---
clients = spark.read.format("hudi").load(SILVER_CLIENTS)
cdr = spark.read.format("hudi").load(SILVER_CDR)

# On enleve les colonnes techniques de Hudi (_hoodie_...), inutiles pour Gold
clients = clients.drop(*[c for c in clients.columns if c.startswith("_hoodie")])
cdr = cdr.drop(*[c for c in cdr.columns if c.startswith("_hoodie")])

clients.createOrReplaceTempView("silver_clients")
cdr.createOrReplaceTempView("silver_cdr")

# --- 2) GOLD avec Spark SQL : une ligne par client ---
gold = spark.sql("""
    SELECT
        c.*,
        COALESCE(u.nb_appels, 0)        AS nb_appels,
        COALESCE(u.duree_totale_s, 0)   AS duree_totale_s,
        u.duree_moyenne_s               AS duree_moyenne_s,
        COALESCE(u.nb_sms, 0)           AS nb_sms,
        COALESCE(u.volume_data_mb, 0.0) AS volume_data_mb
    FROM silver_clients c
    LEFT JOIN (
        SELECT
            client_id,
            SUM(CASE WHEN call_type = 'voice' THEN 1 ELSE 0 END)                AS nb_appels,
            SUM(CASE WHEN call_type = 'voice' THEN duration_seconds ELSE 0 END) AS duree_totale_s,
            AVG(CASE WHEN call_type = 'voice' THEN duration_seconds END)        AS duree_moyenne_s,
            SUM(CASE WHEN call_type = 'sms' THEN 1 ELSE 0 END)                  AS nb_sms,
            SUM(CASE WHEN call_type = 'data' THEN data_volume_mb ELSE 0 END)    AS volume_data_mb
        FROM silver_cdr
        GROUP BY client_id
    ) u ON c.client_id = u.client_id
""")

# Periode observee et date de calcul (pour savoir de quand datent les chiffres)
periode = cdr.agg(F.min("event_timestamp").alias("debut"),
                  F.max("event_timestamp").alias("fin")).collect()[0]
gold = (gold
        .withColumn("periode_debut", F.lit(periode["debut"]))
        .withColumn("periode_fin", F.lit(periode["fin"]))
        .withColumn("date_calcul", F.current_timestamp()))

# --- 3) SAUVEGARDER Gold dans un dossier (Parquet) ---
gold.coalesce(1).write.mode("overwrite").parquet(GOLD_PATH)

# --- 4) CONTROLES QUALITE : on relit ce qu'on vient d'ecrire ---
g = spark.read.parquet(GOLD_PATH)
print("\n=== CONTROLES GOLD ===")
print("Lignes Gold              :", g.count())
print("Clients distincts        :", g.select("client_id").distinct().count())
print("client_id vides          :", g.filter("client_id IS NULL").count())
print("Colonnes                 :", len(g.columns))

# Verification a la main : le total des durees Gold = total des durees Silver CDR (voice)
total_gold = g.agg(F.sum("duree_totale_s")).collect()[0][0]
total_cdr = cdr.filter("call_type = 'voice'").agg(F.sum("duration_seconds")).collect()[0][0]
print("Duree totale Gold / CDR  :", total_gold, "/", total_cdr,
      "-> OK" if total_gold == total_cdr else "-> PROBLEME")

print("Periode observee         :", periode["debut"], "->", periode["fin"])
print("Valeurs vides duree_moy. :", g.filter("duree_moyenne_s IS NULL").count(),
      "(clients sans appel)")

print("\n=== EXTRAIT GOLD ===")
g.select("client_id", "contract", "churn", "nb_appels", "duree_totale_s",
         "duree_moyenne_s", "nb_sms", "volume_data_mb").show(5, truncate=False)
print("Colonnes :", g.columns)