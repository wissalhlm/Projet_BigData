"""Verification que le flux streaming tourne (fiche : Airflow verifie le flux).

Lecture seule : lit la table Delta Gold du streaming et verifie que le
dernier horodatage d'ingestion est recent. A appeler dans le conteneur
spark-batch (accès MinIO/Delta) :

    dcb exec spark-batch python scripts/checks/check_stream.py \
        --table s3a://flightdelay-lake/gold/<table_du_flux> --max-age-minutes 60

Code retour 0 si le flux est frais, 2 sinon (le DAG echoue -> visible).

La table et la colonne d'horodatage sont a aligner avec la sortie reelle du
pipeline de Hajar (M2) : --table et --ts-col.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone

TS_CANDIDATES = ["_ingestion_ts", "ingestion_ts", "ingestion_time", "_silver_ts", "processed_ts", "_gold_ts"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--table", required=True, help="chemin Delta de la table Gold du flux")
    ap.add_argument("--ts-col", help="colonne d'horodatage (defaut : premiere trouvee parmi "
                                     + ", ".join(TS_CANDIDATES) + ")")
    ap.add_argument("--max-age-minutes", type=int, default=60)
    args = ap.parse_args(argv)

    from pyspark.sql import functions as F
    from src.common.spark_session import get_spark

    spark = get_spark("check_stream")
    try:
        df = spark.read.format("delta").load(args.table)
        cols = set(df.columns)
        ts_col = args.ts_col or next((c for c in TS_CANDIDATES if c in cols), None)
        if ts_col is None:
            print(f"[ECART] aucune colonne d'horodatage dans {args.table} : {sorted(cols)}")
            return 2

        # cast : le pipeline streaming stocke ingestion_time en texte
        last = (df.select(F.max(F.col(ts_col).cast("timestamp")).alias("last_ts"), F.count("*").alias("n"))
                .first())
        if last["last_ts"] is None:
            print(f"[ECART] {args.table} : aucune ligne horodatee")
            return 2
        age_min = (datetime.now(timezone.utc) - last["last_ts"].replace(tzinfo=timezone.utc)
                   ).total_seconds() / 60
        status = "OK" if age_min <= args.max_age_minutes else "PERIME"
        print(f"[{status}] {args.table} : {last['n']:,} lignes, "
              f"dernier {ts_col} = {last['last_ts']} (il y a {age_min:.0f} min, "
              f"seuil {args.max_age_minutes} min)")
        return 0 if age_min <= args.max_age_minutes else 2
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
