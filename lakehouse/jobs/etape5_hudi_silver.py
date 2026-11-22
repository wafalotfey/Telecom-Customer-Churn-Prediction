from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import glob
import os
from pathlib import Path

# --- Spark avec Hudi active ---
spark = (
    SparkSession.builder.appName("etape5_hudi")
    .master("local[1]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# --- 1) LIRE le Bronze (comme avant) ---
def lire_parquet(dossier):
    fichiers = glob.glob(dossier + "/*.parquet")
    chemins = [Path(os.path.abspath(f)).as_uri() for f in fichiers]
    return spark.read.parquet(*chemins)

df_clients = lire_parquet("lakehouse/data/bronze/clients").withColumn(
    "event_timestamp", F.to_timestamp("event_timestamp"))
df_cdr = lire_parquet("lakehouse/data/bronze/cdr").withColumn(
    "event_timestamp", F.to_timestamp("event_timestamp"))

SILVER_CLIENTS = Path(os.path.abspath("lakehouse/data/silver/clients")).as_uri()
SILVER_CDR = Path(os.path.abspath("lakehouse/data/silver/cdr")).as_uri()

# --- 2) Reglages Hudi pour la table CLIENTS ---
# recordkey  = la cle qui identifie une fiche (un client)
# precombine = si 2 versions du meme client arrivent, Hudi garde la plus grande
options_clients = {
    "hoodie.table.name": "silver_clients",
    "hoodie.datasource.write.recordkey.field": "client_id",
    "hoodie.datasource.write.precombine.field": "record_version",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
}

# --- 3) Reglages Hudi pour la table CDR ---
options_cdr = {
    "hoodie.table.name": "silver_cdr",
    "hoodie.datasource.write.recordkey.field": "event_id",
    "hoodie.datasource.write.precombine.field": "event_timestamp",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
}

# --- 4) ECRIRE Silver CLIENTS en 2 temps pour VOIR l'upsert ---
# Temps 1 : les fiches de depart (version 1) -> on cree la table
fiches_depart = df_clients.filter(F.col("record_version") == 1)
fiches_depart.write.format("hudi").options(**options_clients).mode("overwrite").save(SILVER_CLIENTS)
print("Apres ecriture 1 (fiches version 1) :",
      spark.read.format("hudi").load(SILVER_CLIENTS).count(), "clients")

# Temps 2 : les mises a jour (version > 1) -> upsert = on remplace, on n'ajoute pas
mises_a_jour = df_clients.filter(F.col("record_version") > 1)
print("Nombre de mises a jour recues        :", mises_a_jour.count())
mises_a_jour.write.format("hudi").options(**options_clients).mode("append").save(SILVER_CLIENTS)

clients_hudi = spark.read.format("hudi").load(SILVER_CLIENTS)
print("Apres ecriture 2 (upsert)            :", clients_hudi.count(), "clients (doit rester 7043)")
print("\n=== Clients mis a jour (version 2) ===")
clients_hudi.filter("record_version > 1").select(
    "client_id", "contract", "record_version", "_hoodie_commit_time"
).show(5, truncate=False)

# --- 5) ECRIRE Silver CDR (la cle event_id evite les doublons) ---
df_cdr.write.format("hudi").options(**options_cdr).mode("overwrite").save(SILVER_CDR)
# On rejoue les memes evenements : ils ne doivent PAS etre comptes deux fois
df_cdr.write.format("hudi").options(**options_cdr).mode("append").save(SILVER_CDR)
cdr_hudi = spark.read.format("hudi").load(SILVER_CDR)
print("Silver CDR apres rejeu :", cdr_hudi.count(), "evenements (doit rester 200)")
print("event_id distincts     :", cdr_hudi.select("event_id").distinct().count())