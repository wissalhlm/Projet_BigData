"""Prediction des retards : gold/predictions -> PostgreSQL.                 [M3 - Wissal]

Charge le modele Production du registre MLflow, applique le Pipeline
(indexeurs + assembleur appris sur 2022-2024) aux vols d'une annee de
gold/ml_features et ecrit :

  - s3a://flightdelay-lake/gold/predictions   (Delta, partition annee)
      flight_id, flight_date, year, month, day_of_week, carrier_code,
      origin, dest, dep_time_block, arr_del15 (reel), prediction (0/1),
      prob_1 (probabilite de retard), predicted_at
  - PostgreSQL public.gold_predictions        (export JDBC, pour Superset)

    dcb exec spark-batch python -m src.ml.prediction.predict --year 2025
    dcb exec spark-batch python -m src.ml.prediction.predict --year 2025 --skip-pg
"""
from __future__ import annotations

import argparse
import sys
import time

from src.ml import spec

OUTPUT_COLUMNS = [
    "flight_id", "flight_date", "year", "month", "day_of_week",
    "carrier_code", "origin", "dest", "dep_time_block",
    spec.TARGET, "prediction", "prob_1", "predicted_at",
]


def predictions_frame(spark, model, features_path: str, year: int):
    """Transforme les vols de `year` et projette les colonnes de sortie."""
    from pyspark.sql import functions as F
    from src.ml.evaluation.evaluate_model import add_prediction_columns

    df = (spark.read.format("delta").load(features_path)
          .where(f"year = {year}"))
    pred = add_prediction_columns(model.transform(df))
    return pred.select(
        *OUTPUT_COLUMNS[:-1],
        F.current_timestamp().alias("predicted_at"),
    )


def write_predictions(df, out_path: str = spec.PREDICTIONS_TABLE,
                      year: int | None = None) -> int:
    from pyspark.sql import functions as F
    n = df.count()
    writer = (df.withColumn("prob_1", F.round(F.col("prob_1"), 6))
              .write.format("delta").mode("overwrite").partitionBy("year")
              .option("overwriteSchema", "true"))
    if year is not None:
        writer = writer.option("replaceWhere", f"year = {year}")
    writer.save(out_path)
    return n


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--model-uri", default=f"models:/{spec.MODEL_NAME}/{spec.MODEL_STAGE}")
    ap.add_argument("--features-path", default=spec.FEATURES_TABLE)
    ap.add_argument("--year", type=int, default=spec.TEST_YEAR)
    ap.add_argument("--out", default=spec.PREDICTIONS_TABLE)
    ap.add_argument("--skip-pg", action="store_true", help="n'exporte pas vers PostgreSQL")
    args = ap.parse_args(argv)

    import mlflow
    mlflow.set_tracking_uri(spec.tracking_uri())

    from src.common.spark_session import get_spark
    from src.ml.evaluation.evaluate_model import load_model

    spark = get_spark("ml_predict")
    t0 = time.time()
    try:
        model = load_model(args.model_uri)
        df = predictions_frame(spark, model, args.features_path, args.year)
        n = write_predictions(df, args.out, args.year)
        print(f"[OK] gold/predictions : {n:,} predictions (annee {args.year}) "
              f"-> {args.out} ({(time.time() - t0) / 60:.1f} min)")

        if not args.skip_pg:
            _export_postgres(spark, df)
        return 0
    finally:
        spark.stop()


def _export_postgres(spark, df) -> None:
    from src.batch.gold.export_gold_postgres import jdbc_options

    opts = jdbc_options()
    n_delta = df.count()
    t0 = time.time()
    (df.repartition(8).write.format("jdbc").options(**opts)
     .option("dbtable", spec.PG_PREDICTIONS_TABLE)
     .option("truncate", "true")
     .option("batchsize", "10000")
     .mode("overwrite")
     .save())
    check = (spark.read.format("jdbc").options(**opts)
             .option("query", f"SELECT COUNT(*) AS n FROM {spec.PG_PREDICTIONS_TABLE}")
             .load().first())
    ok = check["n"] == n_delta
    print(f"[{'OK' if ok else 'ECART':5}] {spec.PG_PREDICTIONS_TABLE:35s} "
          f"lignes={check['n']:,} ({(time.time() - t0) / 60:.1f} min)")
    if not ok:
        raise RuntimeError("Export PostgreSQL : nombre de lignes different")


if __name__ == "__main__":
    sys.exit(main())
