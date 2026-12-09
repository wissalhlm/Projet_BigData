"""
ETAPE 5.3 - Couche SILVER des vols BTS (Delta Lake dans MinIO).            [FICHE] Membre 1

Lit le Bronze, applique le module de nettoyage partage (src/common/cleaning.py) et ecrit :

    s3a://flightdelay-lake/silver/bts_flights              lignes valides, partition year/month
    s3a://flightdelay-lake/silver/bts_flights_quarantine   lignes rejetees + raisons, partition _year/_month

- Schema : src/common/flight_schema.py (proposition M1, version SCHEMA_VERSION).
- Traitement MOIS PAR MOIS (v2) : chaque mois tient largement dans la memoire d'un PC.
  Le controle des doublons reste complet : flight_id contient la date du vol, et chaque fichier
  BTS ne contient que les vols de son mois (inventaire : 0 ligne hors mois).
- Relancer un mois REMPLACE ce mois dans les deux tables (pas de doublon).
- v3 : les mois deja termines (Silver + quarantaine == Bronze) sont SAUTES, sauf avec --force.
  Une nouvelle session Spark par annee + nettoyage apres chaque mois : les fichiers temporaires
  ne s'accumulent plus sur le disque.
- Controle par mois : lignes Bronze == lignes Silver + lignes quarantaine.

Usage :
    dcb exec spark-batch python src/batch/silver/silver_bts.py --years 2024 --months 1
    dcb exec spark-batch python src/batch/silver/silver_bts.py --years 2024
    dcb exec spark-batch python src/batch/silver/silver_bts.py                 # 2020 -> 2025 (reprend ou il s'est arrete)
    dcb exec spark-batch python src/batch/silver/silver_bts.py --years 2024 --force   # refait 2024
"""
from __future__ import annotations

import argparse
import gc
import shutil
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import cleaning as cl
from src.common import config
from src.common.flight_schema import SCHEMA_VERSION

BRONZE_PATH = f"{config.BRONZE_ROOT}/bts_flights"
SILVER_PATH = f"{config.SILVER_ROOT}/bts_flights"
QUARANTINE_PATH = f"{config.SILVER_ROOT}/bts_flights_quarantine"


def write_month(spark: SparkSession, df: DataFrame, path: str, year: int, month: int,
                year_col: str, month_col: str, run_meta: str) -> None:
    """Ecrit un mois en remplacant UNIQUEMENT ce mois si la table existe deja."""
    from delta.tables import DeltaTable

    writer = (df.write.format("delta").mode("overwrite")
              .partitionBy(year_col, month_col)
              .option("userMetadata", run_meta))
    if DeltaTable.isDeltaTable(spark, path):
        writer = writer.option("replaceWhere", f"{year_col} = {year} AND {month_col} = {month}")
    writer.save(path)


def count_month(spark: SparkSession, path: str, year_col: str, month_col: str, year: int, month: int) -> int:
    return (spark.read.format("delta").load(path)
            .where((F.col(year_col) == year) & (F.col(month_col) == month)).count())


def month_counts(spark: SparkSession, path: str, ycol: str, mcol: str, year: int) -> dict:
    """{mois: nombre de lignes} d'une annee, pour les versions VALIDEES de la table (0 si absente)."""
    from delta.tables import DeltaTable
    if not DeltaTable.isDeltaTable(spark, path):
        return {}
    rows = (spark.read.format("delta").load(path).where(F.col(ycol) == year)
            .groupBy(mcol).agg(F.count(F.lit(1)).alias("n")).collect())
    return {r[mcol]: r["n"] for r in rows}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    ap.add_argument("--force", action="store_true", help="refaire aussi les mois deja termines")
    args = ap.parse_args(argv)

    from src.common.spark_session import get_spark

    run_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")
    results, t_start = [], time.time()
    for year in args.years:
        # une session Spark par annee : a l'arret, Spark supprime tous ses fichiers temporaires
        spark = get_spark(f"silver_bts_{year}", {"spark.sql.shuffle.partitions": "8"})
        year_rows, skipped = [], []
        try:
            bronze_all = spark.read.format("delta").load(BRONZE_PATH)
            b_counts = month_counts(spark, BRONZE_PATH, "_year", "_month", year)
            s_counts = month_counts(spark, SILVER_PATH, "year", "month", year)
            q_counts = month_counts(spark, QUARANTINE_PATH, "_year", "_month", year)
            for month in sorted(args.months):
                n_b = b_counts.get(month, 0)
                n_s, n_q = s_counts.get(month, 0), q_counts.get(month, 0)
                if not args.force and n_b > 0 and n_s + n_q == n_b:
                    skipped.append(month)
                    year_rows.append((year, month, n_b, n_s, n_q, True))
                    continue

                t0 = time.time()
                run_meta = f"silver_bts run={run_id} period={year}-{month:02d} schema={SCHEMA_VERSION}"
                bronze = bronze_all.where((F.col("_year") == year) & (F.col("_month") == month))
                n_bronze = bronze.count()

                df = cl.add_duplicate_flag(cl.add_validation(
                    cl.to_silver_columns(bronze, config.PSEUDO_KEY, processing_ts=run_ts)))
                silver, quarantine = cl.split_silver_quarantine(df)

                # Silver : un fichier par mois, trie par date et compagnie (lectures plus rapides)
                write_month(spark, silver.coalesce(1).sortWithinPartitions("flight_date", "carrier_code"),
                            SILVER_PATH, year, month, "year", "month", run_meta)
                write_month(spark, quarantine.coalesce(1), QUARANTINE_PATH, year, month,
                            "_year", "_month", run_meta)

                n_silver = count_month(spark, SILVER_PATH, "year", "month", year, month)
                n_quar = count_month(spark, QUARANTINE_PATH, "_year", "_month", year, month)
                ok = n_bronze == n_silver + n_quar
                year_rows.append((year, month, n_bronze, n_silver, n_quar, ok))
                print(f"    {year}-{month:02d} | Bronze {n_bronze:,} | Silver {n_silver:,} "
                      f"| quarantaine {n_quar:,} | {'OK' if ok else 'ECART'} ({time.time() - t0:.0f}s)")

                # nettoyage apres chaque mois : libere les fichiers temporaires (shuffle) devenus inutiles
                del df, silver, quarantine, bronze
                gc.collect()
                spark.sparkContext._jvm.System.gc()
        finally:
            spark.stop()

        results.extend(year_rows)
        yb, ys, yq = (sum(r[i] for r in year_rows) for i in (2, 3, 4))
        yok = all(r[5] for r in year_rows)
        free_gb = shutil.disk_usage("/tmp").free / 1e9
        print(f"[{'OK' if yok else 'ECART':5}] {year} | {len(year_rows)} mois (deja faits : {skipped or '-'}) "
              f"| Bronze : {yb:,} | Silver : {ys:,} | quarantaine : {yq:,} | disque Docker libre : {free_gb:.1f} Go")

    tb, ts, tq = (sum(r[i] for r in results) for i in (2, 3, 4))
    all_ok = all(r[5] for r in results)
    print(f"\nTables : {SILVER_PATH}\n         {QUARANTINE_PATH}")
    print(f"TOTAL | Bronze : {tb:,} | Silver : {ts:,} | quarantaine : {tq:,} | "
          f"controle : {'OK' if all_ok else 'ECART'} | schema {SCHEMA_VERSION} "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    return 0 if all_ok else 2


if __name__ == "__main__":
    sys.exit(main())
