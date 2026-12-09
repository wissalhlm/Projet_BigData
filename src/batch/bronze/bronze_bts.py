"""
ETAPE 4.3 - Couche BRONZE des vols BTS (Delta Lake dans MinIO).

Lit les CSV prepares (zone staging) et ecrit la table Delta :

    s3a://flightdelay-lake/bronze/bts_flights      partitionnee par _year, _month

Regles (validees en 4.1) :
  1. Table Delta                                   [FICHE]
  2. Toutes les colonnes BTS en texte, sans conversion
  3. Noms de colonnes BTS d'origine conserves
  4. Suppression de la 110e colonne vide et sans nom
  5. _ingestion_ts et _source                      [FICHE]
  6. _source_file et _source_sha256 (tracabilite)
  7. Partitions _year/_month ; relancer un mois remplace UNIQUEMENT ce mois

Les colonnes de partition s'appellent _year/_month (et non year/month) car BTS contient deja
"Year" et "Month" : Spark et Delta ne distinguent pas majuscules et minuscules, deux colonnes
"Year" et "year" seraient en conflit.

Controle : pour chaque mois, lignes Bronze == lignes comptees en staging (4.2).

Usage :
    dcb exec spark-batch python src/batch/bronze/bronze_bts.py --years 2024 --months 1
    dcb exec spark-batch python src/batch/bronze/bronze_bts.py --years 2024
    dcb exec spark-batch python src/batch/bronze/bronze_bts.py                 # 2020 -> 2025
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import config

BRONZE_PATH = f"{config.BRONZE_ROOT}/bts_flights"
STAGING_PREFIX = "staging/bts_csv"
EXPECTED_BTS_COLUMNS = 110          # inventaire : 109 colonnes nommees + 1 vide
EMPTY_TRAILING_COLUMN = "_c109"     # nom donne par Spark a la colonne sans nom


def staging_key(year: int, month: int) -> str:
    return f"{STAGING_PREFIX}/year={year}/month={month:02d}/bts_{year}_{month:02d}.csv.gz"


def read_staging_metadata(s3, months: list[tuple[int, int]]) -> dict[tuple[int, int], dict]:
    """Metadonnees ecrites par stage_bts_csv.py : zip d'origine, empreinte, nombre de lignes."""
    meta = {}
    for y, m in months:
        head = s3.head_object(Bucket=config.LAKE_BUCKET, Key=staging_key(y, m))
        md = head["Metadata"]
        meta[(y, m)] = {
            "source_file": f"{config.LANDING_ROOT}/{md['source_key']}",
            "source_sha256": md["source_sha256"],
            "csv_rows": int(md["csv_rows"]),
        }
    return meta


def build_bronze_df(spark: SparkSession, paths: list[str], meta: dict, ingestion_ts: str) -> DataFrame:
    """Lecture brute des CSV + colonnes techniques. Aucune transformation du contenu BTS."""
    raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)   # tout en texte (regle 2)
        .option("mode", "FAILFAST")     # une ligne mal formee arrete le job au lieu d'etre ignoree
        .option("encoding", "UTF-8")
        .csv(paths)
    )

    if len(raw.columns) != EXPECTED_BTS_COLUMNS or raw.columns[-1] != EMPTY_TRAILING_COLUMN:
        raise ValueError(
            f"En-tete inattendu : {len(raw.columns)} colonnes, derniere = {raw.columns[-1]!r} "
            f"(attendu : {EXPECTED_BTS_COLUMNS} colonnes, derniere = {EMPTY_TRAILING_COLUMN!r})"
        )

    meta_df = spark.createDataFrame(
        [(y, m, v["source_file"], v["source_sha256"]) for (y, m), v in meta.items()],
        "_year int, _month int, _source_file string, _source_sha256 string",
    )

    path_col = F.input_file_name()
    return (
        raw.drop(EMPTY_TRAILING_COLUMN)                                                   # regle 4
        .withColumn("_year", F.regexp_extract(path_col, r"year=(\d{4})", 1).cast("int"))
        .withColumn("_month", F.regexp_extract(path_col, r"month=(\d{2})", 1).cast("int"))
        .join(F.broadcast(meta_df), ["_year", "_month"], "left")                           # regle 6
        .withColumn("_ingestion_ts", F.lit(ingestion_ts).cast("timestamp"))                # regle 5
        .withColumn("_source", F.lit("bts"))                                               # regle 5
    )


def write_bronze(spark: SparkSession, df: DataFrame, year: int, months: list[int], run_id: str) -> None:
    from delta.tables import DeltaTable

    writer = (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_year", "_month")
        .option("userMetadata", f"bronze_bts run={run_id} year={year} months={months}")
    )
    if DeltaTable.isDeltaTable(spark, BRONZE_PATH):
        # regle 7 : on ne remplace QUE les mois traites
        month_list = ",".join(str(m) for m in months)
        writer = writer.option("replaceWhere", f"_year = {year} AND _month IN ({month_list})")
    writer.save(BRONZE_PATH)


def verify_counts(spark: SparkSession, year: int, months: list[int], meta: dict) -> list[tuple]:
    counts = {
        r["_month"]: r["n"]
        for r in spark.read.format("delta").load(BRONZE_PATH)
        .where(F.col("_year") == year).where(F.col("_month").isin(months))
        .groupBy("_month").agg(F.count(F.lit(1)).alias("n")).collect()
    }
    return [(year, m, meta[(year, m)]["csv_rows"], counts.get(m, 0)) for m in months]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    args = ap.parse_args(argv)

    from scripts.minio.create_buckets import s3_client
    from src.common.spark_session import get_spark

    run_ts = datetime.now(timezone.utc)
    run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")
    ingestion_ts = run_ts.strftime("%Y-%m-%d %H:%M:%S")

    s3 = s3_client()
    spark = get_spark("bronze_bts")
    all_checks, t_start = [], time.time()
    try:
        for year in args.years:                     # un job Spark par annee : les mois sont lus en parallele
            t0 = time.time()
            months = sorted(args.months)
            meta = read_staging_metadata(s3, [(year, m) for m in months])
            paths = [f"{config.LAKE_ROOT}/{staging_key(year, m)}" for m in months]
            df = build_bronze_df(spark, paths, meta, ingestion_ts)
            write_bronze(spark, df, year, months, run_id)
            checks = verify_counts(spark, year, months, meta)
            all_checks.extend(checks)
            bad = [c for c in checks if c[2] != c[3]]
            print(f"[{'OK' if not bad else 'ECART':5}] {year} mois={months} "
                  f"lignes={sum(c[3] for c in checks):,} ({time.time() - t0:.0f}s)")
            for y, m, expected, got in bad:
                print(f"        {y}-{m:02d} : staging={expected:,} bronze={got:,}")
    finally:
        spark.stop()

    errors = [c for c in all_checks if c[2] != c[3]]
    total = sum(c[3] for c in all_checks)
    print(f"\nTable : {BRONZE_PATH}")
    print(f"Mois : {len(all_checks)} | lignes Bronze : {total:,} | ecarts : {len(errors)} "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    return 0 if not errors else 2


if __name__ == "__main__":
    sys.exit(main())
