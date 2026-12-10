"""Validation de la cible ML : arr_del15 (retard a l'arrivee >= 15 min).   [M3 - Wissal]

Outil de verification (lecture seule) pour l'etape 1 de la feuille de route :
confirme que la cible proposee par M1 est coherent avec arr_delay_min, mesure
le taux de retard par annee et compte les lignes exclues (cible vide : vols
annules, deroutes, ou trous BTS sans retard enregistre).

    dcb exec spark-batch python -m src.ml.target.build_target --years 2022 2023 2024 2025
"""
from __future__ import annotations

import argparse
import sys

from src.common import config
from src.ml import spec


def target_report(spark, silver_path: str, years: list[int]) -> None:
    from pyspark.sql import functions as F

    df = (spark.read.format("delta").load(silver_path)
          .where(f"year IN ({', '.join(map(str, years))})"))

    print(f"\n{'annee':>6} {'vols':>12} {'cible renseignee':>18} {'retard >=15':>18} "
          f"{'taux':>7} {'incoherents':>12} {'sans cible':>12}")
    total_ok = True
    for row in (df.groupBy("year")
                .agg(
                    F.count("*").alias("n"),
                    F.count(spec.TARGET).alias("labeled"),
                    F.sum(F.col(spec.TARGET)).alias("delayed"),
                    # incoherence : arr_del15 different de (arr_delay_min >= 15)
                    F.sum(F.when(
                        (F.col("arr_delay_min").isNotNull()) &
                        ((F.col(spec.TARGET) == 1) != (F.col("arr_delay_min") >= 15)),
                        1).otherwise(0)).alias("inconsistent"),
                    F.sum(F.when(F.col(spec.TARGET).isNull(), 1).otherwise(0)).alias("unlabeled"),
                ).orderBy("year").collect()):
        rate = (row["delayed"] / row["labeled"]) if row["labeled"] else 0
        ok = row["inconsistent"] == 0
        total_ok &= ok
        print(f"{row['year']:>6} {row['n']:>12,} {row['labeled']:>18,} {row['delayed']:>18,} "
              f"{rate:>6.1%} {row['inconsistent']:>12,} {row['unlabeled']:>12,}")

    # precision de la cible : part des 'sans cible' expliquee par annulation/deroutage
    unexplained = (df.where(F.col(spec.TARGET).isNull() & F.col("cancelled").eqNullSafe(0)
                            & F.col("diverted").eqNullSafe(0)).count())
    print(f"\nLignes sans cible hors annulation/deroutage (trous BTS) : {unexplained:,}")
    print(f"Cohérence arr_del15 = (arr_delay_min >= 15) : {'OK' if total_ok else 'ECART'}")
    return 0 if total_ok else 2


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--silver-path", default=f"{config.SILVER_ROOT}/bts_flights")
    ap.add_argument("--years", type=int, nargs="+", default=spec.ML_YEARS)
    args = ap.parse_args(argv)

    from src.common.spark_session import get_spark
    spark = get_spark("ml_target_check")
    try:
        return target_report(spark, args.silver_path, args.years)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
