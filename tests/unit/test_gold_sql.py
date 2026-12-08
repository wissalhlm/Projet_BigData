"""Tests des requetes Spark SQL du cube Gold (src/batch/gold/gold_cube.py) sur une petite Silver."""
from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from src.batch.gold.gold_cube import SQL
from src.common import cleaning as cl
from tests.unit.bronze_factory import CANCELLED_EMPTY, bronze_df, row


@pytest.fixture(scope="module")
def silver(spark, bts_columns, pseudo_key):
    rows = [
        row("a1", Flight_Number_Reporting_Airline="1", ArrDelay="30.00", ArrDel15="1.00"),
        row("a2", Flight_Number_Reporting_Airline="2", ArrDelay="-5.00", ArrDel15="0.00"),
        row("a3", Flight_Number_Reporting_Airline="3", ArrDelay="10.00", ArrDel15="0.00"),
        row("a4", Flight_Number_Reporting_Airline="4", Cancelled="1.00", CancellationCode="A",
            **{c: "" for c in CANCELLED_EMPTY}),
        row("b1", Flight_Number_Reporting_Airline="5", Reporting_Airline="DL", ArrDelay="60.00", ArrDel15="1.00"),
    ]
    df = cl.add_duplicate_flag(cl.add_validation(cl.to_silver_columns(bronze_df(spark, bts_columns, rows), pseudo_key)))
    s, _ = cl.split_silver_quarantine(df)
    s.createOrReplaceTempView("silver")
    return s


@pytest.mark.parametrize("table", ["flight_performance_cube", "performance_company", "performance_route",
                                   "performance_period"])
def test_total_des_vols_conserve(spark, silver, table):
    assert spark.sql(SQL[table]).agg(F.sum("flights")).first()[0] == silver.count()


def test_aeroports_depart_et_arrivee(spark, silver):
    g = spark.sql(SQL["performance_airport"])
    totals = {r["role"]: r["f"] for r in g.groupBy("role").agg(F.sum("flights").alias("f")).collect()}
    assert totals == {"depart": 5, "arrivee": 5}


def test_taux_calcules_sur_les_bons_denominateurs(spark, silver):
    aa = spark.sql(SQL["performance_company"]).where("carrier_code = '9E'").first()
    assert aa["flights"] == 4 and aa["cancelled_flights"] == 1 and aa["arrived_flights"] == 3
    assert aa["delay_rate"] == pytest.approx(1 / 3, abs=1e-4)       # 1 retard / 3 vols arrives (pas / 4)
    assert aa["cancellation_rate"] == pytest.approx(0.25)
    assert aa["avg_arr_delay_min"] == pytest.approx((30 - 5 + 10) / 3, abs=0.01)
    assert aa["cancelled_carrier"] == 1
