"""Scoring : un score de risque de churn par client, publié en Gold.

Réexécutable sans argument (appelable par Airflow) :
    python ml/src/score.py

Sortie : lakehouse/data/gold/churn_scores (Parquet)
Colonnes (contrat avec la Personne 4) : client_id, score_date, churn_probability, prediction
"""
import shutil

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from features import GOLD_SCORES, MODELS_DIR, get_spark, load_gold, prepare


def main():
    spark = get_spark("churn-score")

    model_path = MODELS_DIR / "best"
    if not model_path.exists():
        raise SystemExit(f"Modèle introuvable : {model_path}. Lancer d'abord ml/src/train.py")
    model = PipelineModel.load(model_path.as_uri())

    # with_label=False : le scoring ne dépend pas de la vraie étiquette
    df = prepare(load_gold(spark), with_label=False)
    pred = model.transform(df)

    scores = pred.select(
        F.col("client_id"),
        F.current_timestamp().alias("score_date"),
        vector_to_array("probability")[1].alias("churn_probability"),
        F.col("prediction").cast("int").alias("prediction"),
    )

    # Écriture : Spark d'abord ; repli pandas si Hadoop/winutils bloque sous Windows
    out = GOLD_SCORES
    try:
        scores.coalesce(1).write.mode("overwrite").parquet(out.as_uri())
    except Exception as e:
        print(f"Écriture Spark impossible ({type(e).__name__}), repli pandas.")
        if out.exists():
            shutil.rmtree(out)
        out.mkdir(parents=True)
        scores.toPandas().to_parquet(out / "part-0.parquet", index=False)

    # Contrôles qualité
    check = spark.read.parquet(out.as_uri())
    n, nd = check.count(), check.select("client_id").distinct().count()
    nb_nulls = check.filter(F.col("churn_probability").isNull()).count()
    print(f"Scores : {n} lignes | clients distincts : {nd} | probabilités nulles : {nb_nulls}")
    assert n == nd, "Un client apparaît plusieurs fois"
    assert nb_nulls == 0, "Probabilités manquantes"
    check.groupBy("prediction").count().show()
    check.show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()