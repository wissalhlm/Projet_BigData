"""
Affiche les VALEURS REELLES des lignes Bronze qui declenchent les regles de rejet / d'avertissement
observees lors du test 6 ans (5.2). Ne modifie rien.

    dcb exec spark-batch python scripts/checks/inspect_bronze_anomalies.py
"""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from src.common import config
from src.common.flight_schema import CRS_HHMM_REGEX
from src.common.spark_session import get_spark

SHOW = ["_year", "_month", "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Origin", "Dest",
        "CRSDepTime", "CRSArrTime", "CRSElapsedTime", "DepTime", "ArrTime", "ArrDelay", "Cancelled", "Diverted"]


def blank(c: str):
    return F.col(c).isNull() | (F.trim(F.col(c)) == "")


def main() -> int:
    spark = get_spark("inspect_anomalies")
    try:
        b = spark.read.format("delta").load(f"{config.BRONZE_ROOT}/bts_flights").select(*SHOW).cache()
        checks = {
            "R05 CRSDepTime invalide": ~blank("CRSDepTime") & ~F.trim("CRSDepTime").rlike(CRS_HHMM_REGEX),
            "R06 CRSArrTime invalide": ~blank("CRSArrTime") & ~F.trim("CRSArrTime").rlike(CRS_HHMM_REGEX),
            "R01 CRSElapsedTime vide": blank("CRSElapsedTime"),
            "R01 numero de vol vide": blank("Flight_Number_Reporting_Airline"),
            "R12 ArrDelay vide, ni annule ni deroute": blank("ArrDelay")
                & (F.col("Cancelled").cast("double") == 0) & (F.col("Diverted").cast("double") == 0),
            "R15 ArrDelay hors [-180 ; 4000]": ~blank("ArrDelay")
                & ~F.col("ArrDelay").cast("double").between(-180, 4000),
        }
        for label, cond in checks.items():
            sub = b.where(cond)
            print(f"\n=== {label} : {sub.count()} ligne(s)")
            if label.startswith("R05"):
                sub.groupBy(F.trim("CRSDepTime").alias("valeur")).count().show(truncate=False)
            elif label.startswith("R06"):
                sub.groupBy(F.trim("CRSArrTime").alias("valeur")).count().show(truncate=False)
            sub.orderBy("_year", "_month").show(8, truncate=False)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
