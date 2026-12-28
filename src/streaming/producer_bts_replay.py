"""
Rejeu des vols BTS dans Kafka (topic flight-events) pour le scoring ML temps reel.

Lit la table Silver Delta `s3a://flightdelay-lake/silver/bts_flights` (produite par le
pipeline batch : upload_bts_landing -> stage -> bronze -> silver), trie les vols par
(date, heure de depart prevue) et les renvoie dans Kafka AU RYTHME D'UNE HORLOGE
SIMULEE : l'ecart entre deux vols successifs est l'ecart horaire reel divise par
--speed (minutes simulees par seconde reelle).

Le format des messages correspond au schema de src/streaming/spark_ml_stream.py
(+ arr_del15, la cible reelle, pour comparer prediction / realite dans le portail).

Ce script doit tourner DANS le conteneur spark-streaming (accès a MinIO via s3a
et a Kafka via le reseau Docker) :

    docker compose exec spark-streaming python src/streaming/producer_bts_replay.py \
        --year 2025 --month 12 --speed 60

    --speed 60  -> 1 heure simulee par seconde reelle (1 jour de vols en ~24 s)
    --limit N   -> s'arrete apres N vols (essai)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date

from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --- Configuration (memes variables d'environnement que les pipelines Spark) ---
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "flight-events"
LAKE = "s3a://flightdelay-lake"
SILVER_PATH = f"{LAKE}/silver/bts_flights"

# Colonnes envoyees dans Kafka = schema d'entree de spark_ml_stream.py + cible reelle
COLUMNS = [
    "flight_id", "flight_date", "year", "carrier_code", "carrier_dot_id",
    "flight_number", "origin", "dest", "dep_time_block", "arr_time_block",
    "crs_dep_time", "crs_arr_time", "month", "day_of_month", "day_of_week",
    "distance_miles", "distance_group", "crs_elapsed_time_min", "arr_del15",
]


def hhmm_to_minutes(value) -> int | None:
    """'0856' -> 536 ; '2400' -> 1440 ; None/invalide -> None."""
    if value is None:
        return None
    s = str(value).strip().zfill(4)
    try:
        hh, mm = int(s[:2]), int(s[2:])
    except ValueError:
        return None
    if hh == 24 and mm == 0:
        return 24 * 60
    if hh > 23 or mm > 59:
        return None
    return hh * 60 + mm


def to_message(row) -> dict:
    d = row.asDict()
    fd = d.get("flight_date")
    if isinstance(fd, date):
        d["flight_date"] = fd.isoformat()
    return {k: d.get(k) for k in COLUMNS}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    ap.add_argument("--speed", type=float, default=60.0,
                    help="minutes simulees par seconde reelle (defaut 60)")
    ap.add_argument("--limit", type=int, default=0, help="nombre max de vols (0 = tout)")
    ap.add_argument("--start-date", default=None,
                    help="ne rejouer qu'a partir de cette date AAAA-MM-JJ")
    args = ap.parse_args()

    spark = SparkSession.builder \
        .appName("BTS_Replay_Producer") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    sent = 0
    t_start = time.time()
    try:
        for month in sorted(args.months):
            # partition pruning : seules les partitions year/month sont lues
            df = (spark.read.format("delta").load(SILVER_PATH)
                  .where((F.col("year") == args.year) & (F.col("month") == month))
                  .select(*COLUMNS))
            if args.start_date:
                df = df.where(F.col("flight_date") >= args.start_date)
            if args.limit and sent >= args.limit:
                break

            # Tri global par date puis heure de depart prevue ; toLocalIterator
            # consomme les partitions triees sans tout charger en memoire.
            n_month = df.count()
            print(f"[replay] {args.year}-{month:02d} : {n_month:,} vols dans Silver", flush=True)

            df_sorted = df.orderBy("flight_date", "crs_dep_time", "flight_id")
            prev_sched: float | None = None
            month_sent = 0

            for row in df_sorted.toLocalIterator():
                msg = to_message(row)
                sched = None
                fd = row["flight_date"]
                dep_min = hhmm_to_minutes(row["crs_dep_time"])
                if fd is not None and dep_min is not None:
                    if isinstance(fd, date):
                        sched = fd.toordinal() * 1440 + dep_min
                    else:
                        sched = None
                if sched is not None and prev_sched is not None:
                    gap_min = max(0.0, sched - prev_sched)
                    time.sleep(gap_min / args.speed)
                if sched is not None:
                    prev_sched = sched

                producer.send(TOPIC, value=msg)
                sent += 1
                month_sent += 1
                if sent % 500 == 0:
                    producer.flush()
                    rate = sent / max(time.time() - t_start, 1e-6)
                    print(f"[replay] {sent:,} vols envoyes ({rate:.0f}/s)", flush=True)
                if args.limit and sent >= args.limit:
                    break
            producer.flush()
            print(f"[replay] {args.year}-{month:02d} termine : {month_sent:,} vols", flush=True)
            if args.limit and sent >= args.limit:
                break
    finally:
        producer.flush()
        producer.close()
        spark.stop()

    print(f"[replay] TERMINE : {sent:,} vols -> topic '{TOPIC}' "
          f"en {(time.time() - t_start) / 60:.1f} min", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
