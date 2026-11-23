from pathlib import Path

from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

REPO_ROOT = Path(__file__).resolve().parents[2]
GOLD_PROFILES = REPO_ROOT / "lakehouse" / "data" / "gold" / "usage_profiles"
GOLD_SCORES = REPO_ROOT / "lakehouse" / "data" / "gold" / "churn_scores"
MODELS_DIR = REPO_ROOT / "artifacts" / "models"        # ignoré par Git
METRICS_DIR = REPO_ROOT / "ml" / "artifacts"           # petits JSON, versionnés

SEED = 42

LABEL_SOURCE = "churn"          # Yes / No : la CIBLE
ID_COL = "client_id"

CATEGORICAL = [
    "gender", "partner", "dependents", "phone_service", "multiple_lines",
    "internet_service", "online_security", "online_backup", "device_protection",
    "tech_support", "streaming_tv", "streaming_movies", "contract",
    "paperless_billing", "payment_method",
]
NUMERIC = [
    "senior_citizen", "tenure", "monthly_charges", "total_charges",
    # usage issu des CDR (SIMULÉS : sans lien réel avec le churn)
    "nb_appels", "duree_totale_s", "duree_moyenne_s", "nb_sms", "volume_data_mb",
]

# Colonne ajoutée par prepare() pour signaler les clients sans appel
INDICATOR = ["a_des_appels"]

EXCLUDED = [
    "churn", "client_id", "event_timestamp", "event_type", "record_version",
    "periode_debut", "periode_fin", "date_calcul",
]

def get_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name).master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def load_gold(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(GOLD_PROFILES.as_uri())


def prepare(df: DataFrame, with_label: bool = True) -> DataFrame:
    """Nettoyage : valeurs manquantes + colonne cible numérique.

    Les imputations utilisent des constantes (0), pas des statistiques calculées
    sur les données : il n'y a donc aucune fuite entre train et test.
    """
    df = (df
          .withColumn("a_des_appels", (F.col("nb_appels") > 0).cast("double"))
          .fillna(0, subset=["duree_moyenne_s", "total_charges"]))
    for c in NUMERIC:
        df = df.withColumn(c, F.col(c).cast("double"))
    if with_label:
        df = df.withColumn("label", F.when(F.col(LABEL_SOURCE) == "Yes", 1.0).otherwise(0.0))
    return df


def preprocessing_stages():
    """StringIndexer -> OneHotEncoder -> VectorAssembler (colonne 'features')."""
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
                for c in CATEGORICAL]
    encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                            outputCols=[f"{c}_ohe" for c in CATEGORICAL],
                            handleInvalid="keep")
    assembler = VectorAssembler(
        inputCols=NUMERIC + INDICATOR + [f"{c}_ohe" for c in CATEGORICAL],
        outputCol="features", handleInvalid="keep")
    return indexers + [encoder, assembler]

def add_class_weight(df: DataFrame) -> DataFrame:
    """Poids 'balanced' : la classe rare (churn) pèse plus, pour gérer le déséquilibre.
    À calculer sur le jeu d'entraînement uniquement."""
    n = df.count()
    n_pos = df.filter(F.col("label") == 1.0).count()
    n_neg = n - n_pos
    w_pos, w_neg = n / (2.0 * n_pos), n / (2.0 * n_neg)
    return df.withColumn("class_weight",
                         F.when(F.col("label") == 1.0, w_pos).otherwise(w_neg))