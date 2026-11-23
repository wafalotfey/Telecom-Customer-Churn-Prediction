import json
import shutil
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as F

from features import (METRICS_DIR, MODELS_DIR, SEED, add_class_weight, get_spark,
                      load_gold, prepare, preprocessing_stages)


def confusion_and_metrics(pred_df):
    """Matrice de confusion + précision/rappel/F1 de la classe 'churn' (1)."""
    rows = pred_df.groupBy("label", "prediction").count().collect()
    c = {(int(r["label"]), int(r["prediction"])): r["count"] for r in rows}
    tn, fp, fn, tp = c.get((0, 0), 0), c.get((0, 1), 0), c.get((1, 0), 0), c.get((1, 1), 0)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    accuracy = (tp + tn) / (tp + tn + fp + fn)
    return {"tn": tn, "fp": fp, "fn": fn, "tp": tp, "accuracy": accuracy,
            "precision": precision, "recall": recall, "f1": f1}


def feature_names(transformed_df):
    """Noms des colonnes du vecteur 'features' (pour interpréter l'importance)."""
    attrs = transformed_df.schema["features"].metadata["ml_attr"]["attrs"]
    flat = [a for group in attrs.values() for a in group]
    names = [None] * (max(a["idx"] for a in flat) + 1)
    for a in flat:
        names[a["idx"]] = a["name"]
    return names


def try_save(model, path):
    try:
        if path.exists():
            shutil.rmtree(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        model.write().overwrite().save(path.as_uri())
        print(f"  modèle sauvegardé : {path}")
        return True
    except Exception as e:  # typiquement winutils/HADOOP_HOME sous Windows
        print(f"  ATTENTION : sauvegarde impossible ({type(e).__name__}). "
              "Sous Windows, lancer via WSL/Docker/Colab. Les métriques restent calculées.")
        return False




def main():
    spark = get_spark("churn-train")

    # 1) Données + split reproductible (pas de dimension temporelle exploitable : split aléatoire)
    df = prepare(load_gold(spark))
    train, test = df.randomSplit([0.8, 0.2], seed=SEED)
    train = add_class_weight(train).cache()
    test = test.cache()
    print(f"Train : {train.count()} lignes | Test : {test.count()} lignes")
    print("Taux de churn train :", round(train.agg(F.avg("label")).first()[0], 3),
          "| test :", round(test.agg(F.avg("label")).first()[0], 3))

    # 2) Les deux modèles + petites grilles d'hyperparamètres
    prep = preprocessing_stages()
    lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="class_weight",
                            maxIter=100)
    gbt = GBTClassifier(featuresCol="features", labelCol="label", weightCol="class_weight",
                        seed=SEED)
    candidates = {
        "logistic_regression": (lr, ParamGridBuilder()
                                .addGrid(lr.regParam, [0.0, 0.01, 0.1])
                                .addGrid(lr.elasticNetParam, [0.0, 0.5]).build()),
        "gbt": (gbt, ParamGridBuilder()
                .addGrid(gbt.maxDepth, [3, 5])
                .addGrid(gbt.maxIter, [20, 50]).build()),
    }
    auc_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")

    results, fitted = {}, {}
    for name, (clf, grid) in candidates.items():
        print(f"\n=== {name} ===")
        cv = CrossValidator(estimator=Pipeline(stages=prep + [clf]), estimatorParamMaps=grid,
                            evaluator=auc_eval, numFolds=3, seed=SEED)
        cv_model = cv.fit(train)
        best = cv_model.bestModel                        # PipelineModel complet
        pred = best.transform(test)
        m = confusion_and_metrics(pred)
        m["roc_auc"] = auc_eval.evaluate(pred)
        m["cv_auc_moyen_meilleur"] = max(cv_model.avgMetrics)
        clf_model = best.stages[-1]
        names = feature_names(pred)
        if name == "logistic_regression":
            imp = [(n, float(v)) for n, v in zip(names, clf_model.coefficients.toArray())]
            imp.sort(key=lambda t: abs(t[1]), reverse=True)
            m["importance_type"] = "coefficient en échelle d'origine (signe = sens de l'effet ; magnitudes comparables seulement entre variables binaires)"
        else:
            imp = [(n, float(v)) for n, v in zip(names, clf_model.featureImportances.toArray())]
            imp.sort(key=lambda t: t[1], reverse=True)
            m["importance_type"] = "featureImportances (somme = 1)"
        m["top_features"] = [{"feature": n, "value": round(v, 4)} for n, v in imp[:15]]
        results[name], fitted[name] = m, best

        print(f"  ROC-AUC {m['roc_auc']:.3f} | précision {m['precision']:.3f} | "
              f"rappel {m['recall']:.3f} | F1 {m['f1']:.3f} | accuracy {m['accuracy']:.3f}")
        print(f"  Matrice de confusion  TN={m['tn']} FP={m['fp']} FN={m['fn']} TP={m['tp']}")
        print("  Top 8 variables :", [(d['feature'], d['value']) for d in m["top_features"][:8]])

    # 3) Meilleur modèle selon le ROC-AUC test (le F1 reste affiché pour comparaison)
    best_name = max(results, key=lambda k: results[k]["roc_auc"])
    print(f"\n>>> Meilleur modèle (ROC-AUC test) : {best_name}")

    for name, model in fitted.items():
        try_save(model, MODELS_DIR / name)
    try_save(fitted[best_name], MODELS_DIR / "best")

    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    out = {"date_entrainement": datetime.now(timezone.utc).isoformat(),
           "seed": SEED, "meilleur_modele": best_name, "modeles": results,
           "note": "Les CDR sont simulés : les variables d'usage n'ont pas de validité prédictive réelle."}
    (METRICS_DIR / "metrics.json").write_text(json.dumps(out, indent=2, ensure_ascii=False),
                                              encoding="utf-8")
    print(f"Métriques écrites dans {METRICS_DIR / 'metrics.json'}")
    spark.stop()


if __name__ == "__main__":
    main()
