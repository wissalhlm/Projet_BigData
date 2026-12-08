"""Fabrique de lignes Bronze realistes (109 colonnes BTS en texte) pour les tests."""
from __future__ import annotations

from pyspark.sql import functions as F

BASE = dict(
    Year="2024", Quarter="1", Month="1", DayofMonth="8", DayOfWeek="1", FlightDate="2024-01-08",
    Reporting_Airline="9E", DOT_ID_Reporting_Airline="20363", Tail_Number="N485PX",
    Flight_Number_Reporting_Airline="4801", OriginAirportID="12953", Origin="LGA", OriginCityName="New York, NY",
    OriginState="NY", DestAirportID="13871", Dest="OMA", DestCityName="Omaha, NE", DestState="NE",
    CRSDepTime="0856", DepTime="0851", DepDelay="-5.00", DepDelayMinutes="0.00", DepDel15="0.00",
    DepTimeBlk="0800-0859", TaxiOut="25.00", WheelsOff="0916", WheelsOn="1120", TaxiIn="4.00", CRSArrTime="1135",
    ArrTime="1124", ArrDelay="-11.00", ArrDelayMinutes="0.00", ArrDel15="0.00", ArrTimeBlk="1100-1159",
    Cancelled="0.00", Diverted="0.00", CRSElapsedTime="219.00", ActualElapsedTime="213.00", AirTime="184.00",
    Distance="1148.00", DistanceGroup="5",
)
CANCELLED_EMPTY = ["DepTime", "DepDelay", "DepDelayMinutes", "DepDel15", "TaxiOut", "WheelsOff", "WheelsOn",
                   "TaxiIn", "ArrTime", "ArrDelay", "ArrDelayMinutes", "ArrDel15", "ActualElapsedTime", "AirTime"]


def row(case: str, ts: str = "2026-12-07 20:00:00", source_file: str = "s3a://l/2024_1.zip", **kw) -> dict:
    r = dict(BASE)
    r.update(kw)
    r.update(_case=case, _ingestion_ts=ts, _source_file=source_file)
    return r


def bronze_df(spark, columns: list[str], rows: list[dict]):
    data = [[r.get(c, "") for c in columns] + [r["_ingestion_ts"], r["_source_file"], "bts", 2024, 1, r["_case"]]
            for r in rows]
    schema = (", ".join(f"`{c}` string" for c in columns)
              + ", _ingestion_ts string, _source_file string, _source string, _year int, _month int, _case string")
    return (spark.createDataFrame(data, schema)
            .withColumn("_ingestion_ts", F.col("_ingestion_ts").cast("timestamp"))
            .withColumn("_source_sha256", F.lit("x")))
