"""Reconciliation batch / streaming dans Gold (fiche, section 3, etape 6).   [M2 - Hajar]

Principe de la fiche : chaque vol a une cle flight_id. Le chemin speed ecrit des lignes
PROVISOIRES (is_provisional = true), puis le batch les remplace par les valeurs consolidees
via un MERGE Delta.

Table cible : s3a://flightdelay-lake/gold/flights_status (une ligne par vol), exportee dans
PostgreSQL (public.gold_flights_status) pour Grafana.

Deux MERGE, dans l'ordre :
  1. flux -> Gold     : les vols notes par spark_ml_stream.py (gold/predictions_stream) entrent en
                        provisoire (prediction du modele, pas encore de resultat officiel) ;
  2. batch -> Gold    : pour chaque vol provisoire present dans Silver (pipeline batch de Samia),
                        les valeurs consolidees (arr_del15, retards en minutes, annulation) remplacent
                        les valeurs provisoires et is_provisional passe a false.
Une ligne deja consolidee n'est jamais reecrite par le flux.

    docker compose exec spark-batch python -m src.streaming.reconcile_flights

Lance aussi par le DAG Airflow flightdelay_pipeline (tache reconcile_stream, apres ml_predict).
Le rejeu porte sur des vols 2025 deja presents dans Silver : ils sont consolides des le premier
lancement. En exploitation reelle, le batch du mois suivant consoliderait les vols du flux.
"""
from __future__ import annotations

import os
import sys
import time

from src.common import config

STREAM_PATH = f"{config.GOLD_ROOT}/predictions_stream"
SILVER_PATH = f"{config.SILVER_ROOT}/bts_flights"
STATUS_PATH = f"{config.GOLD_ROOT}/flights_status"
PG_TABLE = "public.gold_flights_status"

STREAM_COLS = ["flight_id", "flight_date", "year", "month", "carrier_code", "flight_number",
               "origin", "dest", "crs_dep_time", "prob_1", "prediction", "predicted_at"]
BATCH_COLS = ["arr_del15", "arr_delay_min", "dep_delay_min", "cancelled"]


def jdbc_options() -> dict:
    return {
        "url": f"jdbc:postgresql://{os.environ['PG_HOST']}:{os.getenv('PG_PORT', '5432')}/{os.environ['PG_DB']}",
        "user": os.environ["PG_USER"],
        "password": os.environ["PG_PASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def main() -> int:
    from delta.tables import DeltaTable
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from src.common.spark_session import get_spark

    spark = get_spark("reconcile_flights")
    t0 = time.time()
    try:
        if not DeltaTable.isDeltaTable(spark, STREAM_PATH):
            print(f"[INFO] {STREAM_PATH} absente : aucun vol du flux a reconcilier (le scoring temps reel "
                  "n'a pas encore tourne).")
            return 0

        # --- 1. flux -> Gold (provisoire) : dernier score par vol -------------------------
        stream = spark.read.format("delta").load(STREAM_PATH)
        cols = [c for c in STREAM_COLS if c in stream.columns]
        w = Window.partitionBy("flight_id").orderBy(F.col("predicted_at").desc())
        provisional = (stream.select(*cols)
                       .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
                       .withColumn("prediction", F.col("prediction").cast("int"))
                       .withColumn("arr_del15", F.lit(None).cast("int"))
                       .withColumn("arr_delay_min", F.lit(None).cast("double"))
                       .withColumn("dep_delay_min", F.lit(None).cast("double"))
                       .withColumn("cancelled", F.lit(None).cast("int"))
                       .withColumn("is_provisional", F.lit(True))
                       .withColumn("source", F.lit("stream"))
                       .withColumn("updated_at", F.current_timestamp()))

        if not DeltaTable.isDeltaTable(spark, STATUS_PATH):
            provisional.write.format("delta").mode("overwrite").save(STATUS_PATH)
        else:
            (DeltaTable.forPath(spark, STATUS_PATH).alias("g")
             .merge(provisional.alias("s"), "g.flight_id = s.flight_id")
             .whenMatchedUpdate(condition="g.is_provisional = true", set={
                 "prob_1": "s.prob_1", "prediction": "s.prediction",
                 "predicted_at": "s.predicted_at", "updated_at": "s.updated_at"})
             .whenNotMatchedInsertAll()
             .execute())

        # --- 2. batch -> Gold (consolidation) : valeurs officielles de Silver -----------
        status = DeltaTable.forPath(spark, STATUS_PATH)
        pending = status.toDF().filter("is_provisional = true").select("flight_id", "year").distinct()
        years = [r["year"] for r in pending.select("year").distinct().collect() if r["year"] is not None]
        if years:
            silver = spark.read.format("delta").load(SILVER_PATH).where(F.col("year").isin(years))
            bcols = [c for c in BATCH_COLS if c in silver.columns]
            batch = (silver.join(pending.select("flight_id"), "flight_id", "left_semi")
                     .select("flight_id", *bcols)
                     .dropDuplicates(["flight_id"]))
            sets = {c: f"b.{c}" for c in bcols}
            sets.update({"is_provisional": "false", "source": "'batch'", "updated_at": "current_timestamp()"})
            (status.alias("g")
             .merge(batch.alias("b"), "g.flight_id = b.flight_id")
             .whenMatchedUpdate(condition="g.is_provisional = true", set=sets)
             .execute())

        # --- 3. export PostgreSQL + bilan -------------------------------------------------
        final = spark.read.format("delta").load(STATUS_PATH)
        (final.write.format("jdbc").options(**jdbc_options())
         .option("dbtable", PG_TABLE).option("truncate", "true").mode("overwrite").save())
        counts = {r["is_provisional"]: r["n"] for r in final.groupBy("is_provisional").count()
                  .withColumnRenamed("count", "n").collect()}
        print(f"[OK] {STATUS_PATH} : {counts.get(False, 0):,} vols consolides par le batch, "
              f"{counts.get(True, 0):,} encore provisoires -> {PG_TABLE} ({time.time() - t0:.0f}s)")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
