"""
ETAPE 7.2 - Export des tables Gold (Delta, MinIO) vers PostgreSQL.        [FICHE] Membre 1

Fiche, point 8 : "Les tables Gold sont exportees dans PostgreSQL. Superset affiche les analyses."

Chaque table Delta gold/<nom> devient la table PostgreSQL public.gold_<nom> dans la base "flightdelay".
L'export est complet a chaque lancement (les tables Gold sont petites) : la table PostgreSQL est
videe puis rechargee (TRUNCATE), ce qui conserve sa structure pour Superset.

Controle : pour chaque table, nombre de lignes et total des vols identiques dans Delta et PostgreSQL.

Le pilote JDBC PostgreSQL (42.7.9) est integre a l'image Spark (Dockerfile).

    dcb exec spark-batch python src/batch/gold/export_gold_postgres.py
"""
from __future__ import annotations

import os
import sys
import time

from src.common import config

TABLES = ["flight_performance_cube", "performance_company", "performance_airport",
          "performance_route", "performance_period"]


def jdbc_options() -> dict:
    missing = [v for v in ("PG_HOST", "PG_DB", "PG_USER", "PG_PASSWORD") if not os.getenv(v)]
    if missing:
        raise RuntimeError(f"Variables absentes : {missing} (a definir dans le .env, puis recreer spark-batch)")
    return {
        "url": f"jdbc:postgresql://{os.environ['PG_HOST']}:{os.getenv('PG_PORT', '5432')}/{os.environ['PG_DB']}"
               "?reWriteBatchedInserts=true",
        "user": os.environ["PG_USER"],
        "password": os.environ["PG_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def main() -> int:
    from pyspark.sql import functions as F

    from src.common.spark_session import get_spark

    opts = jdbc_options()
    spark = get_spark("export_gold_postgres")
    results, t_start = [], time.time()
    try:
        for name in TABLES:
            t0 = time.time()
            pg_table = f"public.gold_{name}"
            df = spark.read.format("delta").load(f"{config.GOLD_ROOT}/{name}")
            n_delta = df.count()
            flights_delta = df.agg(F.sum("flights")).first()[0]

            (df.repartition(4).write.format("jdbc").options(**opts)
             .option("dbtable", pg_table)
             .option("truncate", "true")        # garde la table (et les jeux de donnees Superset) si elle existe
             .option("batchsize", "10000")
             .mode("overwrite")
             .save())

            check = (spark.read.format("jdbc").options(**opts)
                     .option("query", f"SELECT COUNT(*) AS n, SUM(flights) AS f FROM {pg_table}")
                     .load().first())
            ok = check["n"] == n_delta and int(check["f"]) == int(flights_delta)
            results.append(ok)
            print(f"[{'OK' if ok else 'ECART':5}] {pg_table:38s} lignes Delta={n_delta:>9,}  PostgreSQL={check['n']:>9,}  "
                  f"vols={int(check['f']):,}  ({time.time() - t0:.0f}s)")
    finally:
        spark.stop()

    all_ok = all(results)
    print(f"\nRESULTAT : {'TOUT EST OK' if all_ok else 'ECART DETECTE'} | {len(results)} tables exportees "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    return 0 if all_ok else 2


if __name__ == "__main__":
    sys.exit(main())
