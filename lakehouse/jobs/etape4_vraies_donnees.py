from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("etape4").master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# --- 1) LIRE les vrais fichiers de la personne 1 (Bronze) ---
# On donne a Spark le chemin EXACT de chaque fichier (sans lister le dossier),
# car le listing de dossier plante sous Windows sans winutils
import glob
import os
from pathlib import Path

def lire_parquet(dossier):
    fichiers = glob.glob(dossier + "/*.parquet")
    chemins = [Path(os.path.abspath(f)).as_uri() for f in fichiers]
    print("Fichiers lus :", chemins)
    return spark.read.parquet(*chemins)

df_clients = lire_parquet("lakehouse/data/bronze/clients")
df_cdr = lire_parquet("lakehouse/data/bronze/cdr")

print("Bronze clients :", df_clients.count(), "lignes")
print("Bronze cdr     :", df_cdr.count(), "lignes")

# --- 2) SILVER CLIENTS : une seule fiche (la plus recente) par client ---
df_clients = df_clients.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
fenetre = Window.partitionBy("client_id").orderBy(
    F.col("record_version").desc(), F.col("event_timestamp").desc()
)
silver_clients = (
    df_clients
    .filter(F.col("client_id").isNotNull())
    .withColumn("rang", F.row_number().over(fenetre))
    .filter(F.col("rang") == 1)
    .drop("rang")
)

# --- 3) SILVER CDR : pas de doublons, pas de valeurs invalides ---
cdr_propre = (
    df_cdr
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .dropDuplicates(["event_id"])
)
# evenements valides : type connu, valeurs >= 0, client connu
valide = (
    F.col("call_type").isin("voice", "sms", "data")
    & (F.col("duration_seconds") >= 0)
    & (F.col("data_volume_mb") >= 0)
    & F.col("event_timestamp").isNotNull()
)
cdr_ok = cdr_propre.filter(valide)
cdr_rejetes = cdr_propre.filter(~valide)

# on ne garde que les evenements dont le client existe dans Silver clients
silver_cdr = cdr_ok.join(silver_clients.select("client_id"), "client_id", "left_semi")
cdr_sans_client = cdr_ok.join(silver_clients.select("client_id"), "client_id", "left_anti")

# --- 4) GOLD : une ligne par client ---
silver_clients.createOrReplaceTempView("silver_clients")
silver_cdr.createOrReplaceTempView("silver_cdr")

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

# --- 5) CONTROLES QUALITE ---
print("\n=== CONTROLES ===")
print("Silver clients          :", silver_clients.count())
print("Silver cdr              :", silver_cdr.count())
print("CDR rejetes (invalides) :", cdr_rejetes.count())
print("CDR sans client connu   :", cdr_sans_client.count())
print("Gold lignes             :", gold.count())
print("Gold clients distincts  :", gold.select("client_id").distinct().count())

print("\n=== GOLD : clients avec activite ===")
(gold.filter("nb_appels > 0 OR nb_sms > 0 OR volume_data_mb > 0")
     .select("client_id", "contract", "record_version",
             "nb_appels", "duree_totale_s", "duree_moyenne_s", "nb_sms", "volume_data_mb")
     .orderBy(F.col("nb_appels").desc())
     .show(10, truncate=False))