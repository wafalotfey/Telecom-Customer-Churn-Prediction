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

# Chemins COMPLETS (Hudi n'accepte pas les chemins courts)
SILVER_CLIENTS = os.path.abspath("lakehouse/data/silver/clients")
SILVER_CDR = os.path.abspath("lakehouse/data/silver/cdr")
REJETS_CDR = os.path.abspath("lakehouse/data/silver/rejets_cdr")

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

# --- 4) CONTROLE DES FICHES CLIENTS avant ecriture ---
# Une fiche sans client_id (la cle) ou sans record_version (l'ordre) est inutilisable.
clients_valides = df_clients.filter(
    F.col("client_id").isNotNull() & F.col("record_version").isNotNull())
nb_clients_rejetes = df_clients.count() - clients_valides.count()
print("Fiches clients rejetees (cle ou version vide) :", nb_clients_rejetes)

# --- 5) ECRIRE Silver CLIENTS en 2 temps pour VOIR l'upsert ---
# Temps 1 : les fiches de depart (version 1) -> on cree la table
fiches_depart = clients_valides.filter(F.col("record_version") == 1)
fiches_depart.write.format("hudi").options(**options_clients).mode("overwrite").save(SILVER_CLIENTS)
print("Apres ecriture 1 (fiches version 1) :",
      spark.read.format("hudi").load(SILVER_CLIENTS).count(), "clients")

# Temps 2 : les mises a jour (version > 1) -> upsert = on remplace, on n'ajoute pas
mises_a_jour = clients_valides.filter(F.col("record_version") > 1)
print("Nombre de mises a jour recues        :", mises_a_jour.count())
mises_a_jour.write.format("hudi").options(**options_clients).mode("append").save(SILVER_CLIENTS)

clients_hudi = spark.read.format("hudi").load(SILVER_CLIENTS)
print("Apres ecriture 2 (upsert)            :", clients_hudi.count(), "clients (doit rester 7043)")
print("\n=== Clients mis a jour (version 2) ===")
clients_hudi.filter("record_version > 1").select(
    "client_id", "contract", "record_version", "_hoodie_commit_time"
).show(5, truncate=False)

# --- 6) CONTROLE DES CDR avant ecriture ---
# Un appel est rejete s'il a : une date illisible, un type inconnu, une duree ou un volume
# vide ou negatif. when(...) donne le PREMIER motif qui s'applique ; sans motif = appel valide.
# (On teste aussi les valeurs vides : sans cela, une valeur NULL ne serait ni gardee ni rejetee.)
types_ok = ["voice", "sms", "data"]
motif = (
    F.when(F.col("event_id").isNull(), "event_id vide")
     .when(F.col("event_timestamp").isNull(), "date invalide")
     .when(F.col("call_type").isNull() | ~F.col("call_type").isin(types_ok), "type inconnu")
     .when(F.col("duration_seconds").isNull() | (F.col("duration_seconds") < 0), "duree invalide")
     .when(F.col("data_volume_mb").isNull() | (F.col("data_volume_mb") < 0), "volume invalide")
)
cdr_etiquete = df_cdr.withColumn("motif_rejet", motif)
cdr_ok = cdr_etiquete.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
cdr_invalides = cdr_etiquete.filter(F.col("motif_rejet").isNotNull())

# Integrite : un appel doit appartenir a un client qui existe dans Silver clients
ids_clients = clients_hudi.select("client_id").distinct()
cdr_connus = cdr_ok.join(ids_clients, "client_id", "left_semi")
cdr_orphelins = (cdr_ok.join(ids_clients, "client_id", "left_anti")
                 .withColumn("motif_rejet", F.lit("client inconnu")))

# Table des rejets : on GARDE les appels refuses avec leur motif (pour enqueter)
rejets = cdr_invalides.unionByName(cdr_orphelins)
rejets.write.mode("overwrite").parquet(REJETS_CDR)

print("\n=== CONTROLE CDR ===")
print("CDR recus (Bronze)          :", df_cdr.count())
print("CDR invalides               :", cdr_invalides.count())
print("CDR sans client connu       :", cdr_orphelins.count())
print("CDR gardes pour Silver      :", cdr_connus.count())
print("Motifs de rejet :")
rejets.groupBy("motif_rejet").count().show(truncate=False)

# --- 7) ECRIRE Silver CDR (la cle event_id evite les doublons) ---
cdr_connus.write.format("hudi").options(**options_cdr).mode("overwrite").save(SILVER_CDR)
# On rejoue les memes evenements : ils ne doivent PAS etre comptes deux fois
cdr_connus.write.format("hudi").options(**options_cdr).mode("append").save(SILVER_CDR)
cdr_hudi = spark.read.format("hudi").load(SILVER_CDR)
print("Silver CDR apres rejeu :", cdr_hudi.count(), "evenements (doit rester", cdr_connus.count(), ")")
print("event_id distincts     :", cdr_hudi.select("event_id").distinct().count())
