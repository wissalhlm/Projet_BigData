"""Evaluation des modeles de retard : AUC, precision, rappel, F1.          [M3 - Wissal]

Fiche : "Suivre les performances du modele avec MLflow (AUC, precision,
rappel, F1)". Les metriques sont calculees sur le test 2025 (validation
chronologique : entrainement 2022-2024).

Peu importe le detail : la metrique de selection par defaut est le F1 de la
classe positive (retard), plus pertinent que l'AUC sur des donnees
desequilibrees (~19 % de retards) ; AUC et AUPR sont aussi rapportes.

    dcb exec spark-batch python -m src.ml.evaluation.evaluate_model \
        --model-uri models:/flightdelay-arr-delay/Production --year 2025
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from src.ml import spec


def add_prediction_columns(pred_df):
    """Colonne scalaire de probabilite de la classe 1 + prediction entiere.

    'probability' est un VectorUDT (pas accessible par getItem en SQL) :
    l'extraction passe par un UDF (v[1] = P(arr_del15 = 1), labels {0.0, 1.0}).
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType

    @F.udf(DoubleType())
    def _pos_prob(v):
        return float(v[1]) if v is not None else None

    return (pred_df
            .withColumn("prob_1", _pos_prob(F.col("probability")))
            .withColumn("prediction", F.col("prediction").cast("int")))


def compute_metrics(df) -> dict:
    """Metriques binaires sur un df deja transforme (colonnes prediction,
    prob_1, arr_del15). Calcul deterministe en SQL pour P/R/F1 + evaluateurs
    MLlib pour AUC / AUPR."""
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    row = (df.agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("prediction") == 1, 1).otherwise(0)).alias("pred_pos"),
        F.sum(F.when((F.col("prediction") == 1) & (F.col(spec.TARGET) == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("prediction") == 1) & (F.col(spec.TARGET) == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("prediction") == 0) & (F.col(spec.TARGET) == 1), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("prediction") == 0) & (F.col(spec.TARGET) == 0), 1).otherwise(0)).alias("tn"),
        F.sum(F.col(spec.TARGET)).alias("actual_pos"),
    ).first())

    tp, fp, fn, tn = int(row["tp"]), int(row["fp"]), int(row["fn"]), int(row["tn"])
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    accuracy = (tp + tn) / row["n"] if row["n"] else 0.0

    evaluator = BinaryClassificationEvaluator(
        labelCol=spec.TARGET, rawPredictionCol="prob_1", metricName="areaUnderROC")
    auc = evaluator.evaluate(df)
    evaluator.setMetricName("areaUnderPR")
    auprc = evaluator.evaluate(df)

    return {
        "n": int(row["n"]),
        "predicted_delayed": int(row["pred_pos"]),
        "actual_delayed": int(row["actual_pos"]),
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "accuracy": round(accuracy, 4),
        "auc": round(auc, 4),
        "auprc": round(auprc, 4),
    }


def evaluate_model(spark, model, features_path: str = spec.FEATURES_TABLE,
                   year: int = spec.TEST_YEAR) -> tuple[dict, object]:
    """Transforme les vols de `year` et renvoie (metriques, df predictions)."""
    df = (spark.read.format("delta").load(features_path)
          .where(f"year = {year}"))
    pred = add_prediction_columns(model.transform(df))
    return compute_metrics(pred), pred


def load_model(model_uri: str):
    import mlflow.spark  # noqa: F401 - enregistre le flavor pyspark
    import mlflow
    return mlflow.spark.load_model(model_uri)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model-uri", required=True,
                    help="ex. runs:/<run_id>/model ou models:/<nom>/<stage>")
    ap.add_argument("--features-path", default=spec.FEATURES_TABLE)
    ap.add_argument("--year", type=int, default=spec.TEST_YEAR)
    ap.add_argument("--out", help="fichier JSON pour sauvegarder les metriques")
    args = ap.parse_args(argv)

    import mlflow
    mlflow.set_tracking_uri(spec.tracking_uri())

    from src.common.spark_session import get_spark
    spark = get_spark("ml_evaluate")
    t0 = time.time()
    try:
        model = load_model(args.model_uri)
        metrics, _ = evaluate_model(spark, model, args.features_path, args.year)
    finally:
        spark.stop()

    print(f"\nEvaluation {args.model_uri} sur {args.year} "
          f"({(time.time() - t0) / 60:.1f} min) :")
    for k, v in metrics.items():
        print(f"  {k:>20} : {v}")
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump({"model_uri": args.model_uri, "year": args.year, **metrics}, f,
                      indent=2, ensure_ascii=False)
        print(f"Metriques ecrites dans {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
