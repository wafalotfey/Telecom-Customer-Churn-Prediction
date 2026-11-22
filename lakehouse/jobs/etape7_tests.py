import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("etape7_tests")
    .master("local[1]")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Tables de TEST (separees des vraies tables Silver)
T_CLIENTS = os.path.abspath("lakehouse/data/silver/_tests/clients")
T_CDR = os.path.abspath("lakehouse/data/silver/_tests/cdr")

options_clients = {
    "hoodie.table.name": "test_clients",
    "hoodie.datasource.write.recordkey.field": "client_id",
    "hoodie.datasource.write.precombine.field": "record_version",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
}
options_cdr = {
    "hoodie.table.name": "test_cdr",
    "hoodie.datasource.write.recordkey.field": "event_id",
    "hoodie.datasource.write.precombine.field": "event_timestamp",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
}

resultats = []

def verifier(nom, condition, detail=""):
    etat = "PASS" if condition else "FAIL"
    resultats.append(condition)
    print(f"[{etat}] {nom} {detail}")

def clients_df(lignes):
    df = spark.createDataFrame(lignes, ["client_id", "event_timestamp", "record_version", "contract"])
    return df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))

def cdr_df(lignes):
    df = spark.createDataFrame(
        lignes, ["event_id", "client_id", "event_timestamp", "call_type", "duration_seconds"])
    return df.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))

# ---------- TEST 1 : upsert d'une fiche client ----------
v1 = clients_df([("7590-VHVEG", "2026-11-08T10:00:00Z", 1, "Month-to-month"),
                 ("5575-GNVDE", "2026-11-08T10:00:00Z", 1, "Month-to-month")])
v2 = clients_df([("7590-VHVEG", "2026-11-09T10:00:00Z", 2, "One year")])
v1.write.format("hudi").options(**options_clients).mode("overwrite").save(T_CLIENTS)
v2.write.format("hudi").options(**options_clients).mode("append").save(T_CLIENTS)
c = spark.read.format("hudi").load(T_CLIENTS)
fiche = c.filter("client_id = '7590-VHVEG'").collect()
verifier("1. Upsert : une seule ligne pour 7590-VHVEG", len(fiche) == 1)
verifier("1. Upsert : contrat 'One year', version 2",
         len(fiche) == 1 and fiche[0]["contract"] == "One year" and fiche[0]["record_version"] == 2)

# ---------- TEST 2 : rejouer une ANCIENNE version ----------
v1.filter("client_id = '7590-VHVEG'").write.format("hudi").options(**options_clients).mode("append").save(T_CLIENTS)
c = spark.read.format("hudi").load(T_CLIENTS)
fiche = c.filter("client_id = '7590-VHVEG'").collect()
verifier("2. Ancienne version rejouee : la version 2 reste",
         len(fiche) == 1 and fiche[0]["record_version"] == 2,
         f"(version vue : {fiche[0]['record_version']})" if fiche else "")

# ---------- TEST 3 : doublon CDR ----------
cdr = cdr_df([("A1", "7590-VHVEG", "2026-11-08T10:05:00Z", "voice", 60),
              ("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120),
              ("A3", "7590-VHVEG", "2026-11-08T12:00:00Z", "sms", 0)])
rejeu = cdr_df([("A2", "7590-VHVEG", "2026-11-08T11:00:00Z", "voice", 120)])
cdr.write.format("hudi").options(**options_cdr).mode("overwrite").save(T_CDR)
rejeu.write.format("hudi").options(**options_cdr).mode("append").save(T_CDR)
silver_cdr = spark.read.format("hudi").load(T_CDR)
verifier("3. Doublon CDR : 3 evenements (pas 4)", silver_cdr.count() == 3,
         f"(vu : {silver_cdr.count()})")
verifier("3. Doublon CDR : A2 present une seule fois",
         silver_cdr.filter("event_id = 'A2'").count() == 1)

# ---------- TEST 4 : donnees invalides detectees ----------
brut = cdr_df([("B1", "7590-VHVEG", "2026-11-08T10:00:00Z", "voice", 30),     # valide
               ("B2", "7590-VHVEG", "2026-11-08T10:00:00Z", "voice", -5),     # duree negative
               ("B3", "7590-VHVEG", "2026-11-08T10:00:00Z", "fax", 10),       # type inconnu
               ("B4", "9999-ZZZZZ", "2026-11-08T10:00:00Z", "voice", 20)])    # client inconnu
brut = brut.withColumn("data_volume_mb", F.lit(0.0))
valide = (F.col("call_type").isin("voice", "sms", "data")
          & (F.col("duration_seconds") >= 0) & (F.col("data_volume_mb") >= 0))
rejetes = brut.filter(~valide)
ok = brut.filter(valide)
sans_client = ok.join(c.select("client_id"), "client_id", "left_anti")
verifier("4. Invalides : 2 rejetes (duree negative + type inconnu)", rejetes.count() == 2,
         f"(vu : {rejetes.count()})")
verifier("4. Invalides : 1 evenement sans client connu", sans_client.count() == 1,
         f"(vu : {sans_client.count()})")

# ---------- TEST 5 : profil Gold ----------
c.createOrReplaceTempView("t_clients")
silver_cdr.createOrReplaceTempView("t_cdr")
gold = spark.sql("""
    SELECT c.client_id,
           COALESCE(u.nb_appels, 0) AS nb_appels,
           COALESCE(u.duree_totale_s, 0) AS duree_totale_s,
           u.duree_moyenne_s AS duree_moyenne_s,
           COALESCE(u.nb_sms, 0) AS nb_sms
    FROM t_clients c
    LEFT JOIN (
        SELECT client_id,
               SUM(CASE WHEN call_type = 'voice' THEN 1 ELSE 0 END) AS nb_appels,
               SUM(CASE WHEN call_type = 'voice' THEN duration_seconds ELSE 0 END) AS duree_totale_s,
               AVG(CASE WHEN call_type = 'voice' THEN duration_seconds END) AS duree_moyenne_s,
               SUM(CASE WHEN call_type = 'sms' THEN 1 ELSE 0 END) AS nb_sms
        FROM t_cdr GROUP BY client_id
    ) u ON c.client_id = u.client_id
""")
g1 = gold.filter("client_id = '7590-VHVEG'").collect()[0]
g2 = gold.filter("client_id = '5575-GNVDE'").collect()
verifier("5. Gold : 2 lignes (un client avec appels, un sans)", gold.count() == 2)
verifier("5. Gold 7590-VHVEG : 2 appels, 180 s, moyenne 90 s, 1 SMS",
         g1["nb_appels"] == 2 and g1["duree_totale_s"] == 180
         and g1["duree_moyenne_s"] == 90.0 and g1["nb_sms"] == 1)
verifier("5. Gold 5575-GNVDE : visible, 0 appel, moyenne vide",
         len(g2) == 1 and g2[0]["nb_appels"] == 0 and g2[0]["duree_moyenne_s"] is None)

print(f"\n=== RESULTAT : {sum(resultats)} / {len(resultats)} tests reussis ===")