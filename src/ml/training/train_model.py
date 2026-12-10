"""Entrainement des modeles Spark MLlib : regression logistique + GBT.     [M3 - Wissal]

Fiche : "Entrainement et comparaison des modeles Spark MLlib (Regression
logistique, GBT)" + "Suivi des experiences avec MLflow".

- Donnees : gold/ml_features (etape precedente de src/ml/run_ml.py)
- Decoupage chronologique : train 2022-2024, test 2025 (jamais melanges)
- Echantillonnage : --sample-fraction (defaut 5 % du train, ~1 M vols) pour
  rester dans la RAM du PC ; le test 2025 est evalue en entier.
- Desequilibre (~19 % de retards) : poids par classe (weightCol) calcule sur
  le train non echantillonne.
- Chaque modele = un run MLflow (parametres + metriques test + modele
  enregistre) ; le meilleur (selon --select-by, defaut f1) est annonce pour
  l'etape register_model.

    dcb exec spark-batch python -m src.ml.training.train_model --sample-fraction 0.05
"""
from __future__ import annotations

import argparse
import sys
import time

from src.ml import spec
from src.ml.evaluation.evaluate_model import add_prediction_columns, compute_metrics
from src.ml.features.build_features import CATEGORICAL_FEATURES, NUMERIC_FEATURES, feature_pipeline


def class_weights(train_df):
    """Poids equilibres par classe, calcules sur le train COMPLET (pas sur
    l'echantillon) : w = N / (2 * effectif de la classe)."""
    from pyspark.sql import functions as F
    counts = (train_df.groupBy(spec.TARGET).count().collect())
    n = sum(r["count"] for r in counts)
    pos = next((r["count"] for r in counts if r[spec.TARGET] == 1), 0)
    neg = n - pos
    w_pos = n / (2 * pos) if pos else 1.0
    w_neg = n / (2 * neg) if neg else 1.0
    return w_pos, w_neg


def make_estimator(model_type: str, args):
    if model_type == "lr":
        from pyspark.ml.classification import LogisticRegression
        return LogisticRegression(
            featuresCol="features", labelCol=spec.TARGET, weightCol="_weight",
            maxIter=args.lr_max_iter, standardization=True)
    if model_type == "gbt":
        from pyspark.ml.classification import GBTClassifier
        # maxBins doit etre >= au nombre de categories de chaque feature
        # categorielle (origin/dest ~ 370 aeroports + indice "invalid") ;
        # 1024 couvre large et binne aussi les features continues.
        return GBTClassifier(
            featuresCol="features", labelCol=spec.TARGET, weightCol="_weight",
            maxIter=args.gbt_max_iter, maxDepth=args.gbt_max_depth,
            maxBins=args.gbt_max_bins,
            subsamplingRate=0.8, seed=args.seed)
    raise ValueError(f"modele inconnu : {model_type}")


def train_one(spark, model_type: str, train_df, test_df, args) -> dict:
    """Ajuste un modele, evalue sur 2025, loggue le run MLflow."""
    import mlflow

    t0 = time.time()
    pipeline = feature_pipeline(make_estimator(model_type, args))
    model = pipeline.fit(train_df)
    fit_s = time.time() - t0

    pred = add_prediction_columns(model.transform(test_df))
    metrics = compute_metrics(pred)
    metrics["fit_seconds"] = round(fit_s, 1)

    params = {
        "model_type": model_type,
        "sample_fraction": args.sample_fraction,
        "train_years": ",".join(map(str, args.train_years)),
        "test_year": args.test_year,
        "numeric_features": ",".join(NUMERIC_FEATURES),
        "categorical_features": ",".join(CATEGORICAL_FEATURES),
        "spark_version": spark.version,
        "delta_version": "3.3.2",
    }
    if model_type == "lr":
        params["lr_max_iter"] = args.lr_max_iter
    else:
        params.update({"gbt_max_iter": args.gbt_max_iter, "gbt_max_depth": args.gbt_max_depth,
                       "gbt_max_bins": args.gbt_max_bins})

    with mlflow.start_run(run_name=f"{model_type}-seed{args.seed}") as run:
        mlflow.set_tag("model_type", model_type)
        mlflow.set_tag("split", "train=2022-2024/test=2025")
        mlflow.log_params(params)
        mlflow.log_metrics({k: v for k, v in metrics.items() if isinstance(v, (int, float))})
        mlflow.spark.log_model(model, "model")
        run_id = run.info.run_id

    metrics["run_id"] = run_id
    print(f"[{model_type:>3}] AUC={metrics['auc']:.4f} F1={metrics['f1']:.4f} "
          f"P={metrics['precision']:.4f} R={metrics['recall']:.4f} "
          f"({fit_s / 60:.1f} min ajustement) run={run_id}")
    return metrics


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--features-path", default=spec.FEATURES_TABLE)
    ap.add_argument("--experiment", default=spec.EXPERIMENT_NAME)
    ap.add_argument("--models", nargs="+", choices=["lr", "gbt"], default=["lr", "gbt"])
    ap.add_argument("--sample-fraction", type=float, default=0.05,
                    help="fraction du train 2022-2024 (defaut 0.05 ~ 1 M vols)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--train-years", type=int, nargs="+", default=spec.TRAIN_YEARS)
    ap.add_argument("--test-year", type=int, default=spec.TEST_YEAR)
    ap.add_argument("--lr-max-iter", type=int, default=100)
    ap.add_argument("--gbt-max-iter", type=int, default=20)
    ap.add_argument("--gbt-max-depth", type=int, default=5)
    ap.add_argument("--gbt-max-bins", type=int, default=1024,
                    help=">= cardinalite max des categoriels (origin/dest ~ 370)")
    ap.add_argument("--select-by", choices=["f1", "auc"], default="f1",
                    help="metrique qui departage lr/gbt")
    args = ap.parse_args(argv)

    import mlflow
    mlflow.set_tracking_uri(spec.tracking_uri())
    mlflow.set_experiment(args.experiment)

    from pyspark.sql import functions as F
    from src.common.spark_session import get_spark

    spark = get_spark("ml_train")
    t_start = time.time()
    try:
        features = spark.read.format("delta").load(args.features_path)
        train_full = features.where(
            f"year IN ({', '.join(map(str, args.train_years))})")
        test = features.where(f"year = {args.test_year}")

        w_pos, w_neg = class_weights(train_full)
        print(f"Poids classes : positif={w_pos:.3f} negatif={w_neg:.3f} "
              f"(train {args.train_years}, test {args.test_year})")

        train = (train_full.sample(args.sample_fraction, seed=args.seed)
                 .withColumn("_weight", F.when(F.col(spec.TARGET) == 1, F.lit(w_pos))
                             .otherwise(F.lit(w_neg))))
        # le test n'a pas besoin de _weight (utilisee seulement à l'ajustement)
        test = test.withColumn("_weight", F.lit(1.0))

        results = {}
        for m in args.models:
            results[m] = train_one(spark, m, train, test, args)

        best = max(results, key=lambda m: results[m][args.select_by])
        print(f"\nMEILLEUR MODELE ({args.select_by}) : {best} "
              f"run={results[best]['run_id']}")
        for m, r in results.items():
            print(f"  {m}: f1={r['f1']:.4f} auc={r['auc']:.4f} run={r['run_id']}")
        print(f"Duree totale : {(time.time() - t_start) / 60:.1f} min")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
