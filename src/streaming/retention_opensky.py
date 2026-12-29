"""Conservation des donnees OpenSky (fiche, section 5 : gouvernance et RGPD).   [M2 - Hajar]

Regles de la fiche :
  - l'identifiant d'un avion prive peut identifier indirectement son proprietaire :
    seuls les vols COMMERCIAUX sont conserves ;
  - les donnees brutes OpenSky sont supprimees apres 30 jours.

Ce script applique ces regles aux donnees deja stockees (le filtre commercial est aussi
applique a l'entree par spark_pipeline.py) :
  1. Bronze  bronze/aircraft_states          : suppression des messages de plus de 30 jours ;
  2. Silver  silver/aircraft_states,
     Gold    gold/flights_live, gold/flights : suppression des avions non commerciaux et
                                              des positions de plus de 30 jours ;
  3. PostgreSQL gold_flights_live / gold_flights : memes suppressions ;
  4. VACUUM Delta (retention par defaut de 7 jours) : les fichiers supprimes disparaissent
     physiquement ensuite, l'historique recent reste consultable.

    docker compose exec spark-batch python -m src.streaming.retention_opensky [--days 30] [--dry-run]

Planifie chaque nuit par le DAG Airflow opensky_retention.
"""
from __future__ import annotations

import argparse
import os
import sys

from src.common import config

BRONZE = [f"{config.BRONZE_ROOT}/aircraft_states"]
DERIVED = [f"{config.SILVER_ROOT}/aircraft_states", f"{config.GOLD_ROOT}/flights_live",
           f"{config.GOLD_ROOT}/flights"]
PG_TABLES = ["gold_flights_live", "gold_flights"]

COMMERCIAL_SQL = "trim(callsign) RLIKE '^[A-Z]{3}[0-9][0-9A-Z]{0,3}$'"          # Spark SQL
COMMERCIAL_PG = "trim(callsign) ~ '^[A-Z]{3}[0-9][0-9A-Z]{0,3}$'"               # PostgreSQL


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=int, default=30, help="duree de conservation (defaut : 30 jours, fiche)")
    ap.add_argument("--dry-run", action="store_true", help="compte sans supprimer")
    args = ap.parse_args(argv)

    from delta.tables import DeltaTable
    from src.common.spark_session import get_spark

    spark = get_spark("retention_opensky")
    old = f"to_timestamp(ingestion_time) < current_timestamp() - INTERVAL {args.days} DAYS"
    try:
        def purge(path: str, condition: str) -> None:
            if not DeltaTable.isDeltaTable(spark, path):
                print(f"[--]   {path} : table absente")
                return
            table = DeltaTable.forPath(spark, path)
            cols = set(table.toDF().columns)
            if "callsign" not in cols and "callsign" in condition:
                condition = old
            n = table.toDF().filter(condition).count()
            if not args.dry_run and n:
                table.delete(condition)
                table.vacuum()
            print(f"[{'TEST' if args.dry_run else 'OK':4}] {path} : {n:,} lignes "
                  f"{'a supprimer' if args.dry_run else 'supprimees'}")

        for path in BRONZE:
            purge(path, old)
        for path in DERIVED:
            purge(path, f"({old}) OR NOT ({COMMERCIAL_SQL})")

        # PostgreSQL : via le pilote JDBC deja present dans l'image Spark
        jvm = spark.sparkContext._gateway.jvm
        url = f"jdbc:postgresql://{os.environ['PG_HOST']}:{os.getenv('PG_PORT', '5432')}/{os.environ['PG_DB']}"
        conn = jvm.java.sql.DriverManager.getConnection(url, os.environ["PG_USER"], os.environ["PG_PASSWORD"])
        try:
            for table in PG_TABLES:
                exists = conn.createStatement().executeQuery(
                    f"SELECT to_regclass('public.{table}') IS NOT NULL")
                exists.next()
                if not exists.getBoolean(1):
                    print(f"[--]   PostgreSQL {table} : table absente")
                    continue
                where = (f"ingestion_time::timestamp < now() - interval '{args.days} days' "
                         f"OR NOT ({COMMERCIAL_PG})")
                if args.dry_run:
                    rs = conn.createStatement().executeQuery(f"SELECT COUNT(*) FROM public.{table} WHERE {where}")
                    rs.next()
                    n = rs.getLong(1)
                else:
                    n = conn.createStatement().executeUpdate(f"DELETE FROM public.{table} WHERE {where}")
                print(f"[{'TEST' if args.dry_run else 'OK':4}] PostgreSQL {table} : {n:,} lignes "
                      f"{'a supprimer' if args.dry_run else 'supprimees'}")
        finally:
            conn.close()
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
