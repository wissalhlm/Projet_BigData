"""
Tests d'integration sur les VRAIES tables (a lancer dans le conteneur spark-batch) :

    dcb exec spark-batch python -m pytest -m integration

Verifie la coherence des volumes de bout en bout : inventaire -> Bronze -> Silver + quarantaine -> Gold -> PostgreSQL.
"""
from __future__ import annotations

import csv
import os

import pytest

from tests.conftest import ROOT

pytestmark = pytest.mark.integration

EXPECTED_BTS_ROWS = {2020: 4_688_354, 2021: 5_995_397, 2022: 6_729_125,
                     2023: 6_847_899, 2024: 7_079_061, 2025: 7_001_619}


@pytest.fixture(scope="module")
def lake():
    if not os.getenv("S3_ACCESS_KEY"):
        pytest.skip("Pas d'acces MinIO : lancer dans le conteneur spark-batch")
    from pyspark.sql import functions as F

    from src.common import config
    from src.common.spark_session import get_spark
    spark = get_spark("tests-integration")
    read = lambda p: spark.read.format("delta").load(p)  # noqa: E731
    yield {"spark": spark, "F": F, "config": config,
           "bronze": read(f"{config.BRONZE_ROOT}/bts_flights"),
           "silver": read(f"{config.SILVER_ROOT}/bts_flights"),
           "quarantine": read(f"{config.SILVER_ROOT}/bts_flights_quarantine"),
           "read": read}
    spark.stop()


def test_bronze_egal_inventaire_par_annee(lake):
    F = lake["F"]
    got = {r["_year"]: r["n"] for r in lake["bronze"].groupBy("_year").agg(F.count(F.lit(1)).alias("n")).collect()}
    assert got == EXPECTED_BTS_ROWS


def test_silver_plus_quarantaine_egal_bronze(lake):
    assert lake["silver"].count() + lake["quarantine"].count() == lake["bronze"].count()


@pytest.mark.parametrize("year", sorted(EXPECTED_BTS_ROWS))
def test_flight_id_unique_dans_silver(lake, year):
    """Par annee : flight_id contient la date, deux annees ne peuvent pas partager un identifiant."""
    s = lake["silver"].where(lake["F"].col("year") == year)
    assert s.select("flight_id").distinct().count() == s.count()


@pytest.mark.parametrize("table", ["flight_performance_cube", "performance_company", "performance_route",
                                   "performance_period"])
def test_gold_total_egal_silver(lake, table):
    F = lake["F"]
    g = lake["read"](f"{lake['config'].GOLD_ROOT}/{table}")
    assert g.agg(F.sum("flights")).first()[0] == lake["silver"].count()


def test_postgresql_egal_gold(lake):
    if not os.getenv("PG_PASSWORD"):
        pytest.skip("PostgreSQL non configure")
    from src.batch.gold.export_gold_postgres import TABLES, jdbc_options
    opts = jdbc_options()
    for t in TABLES:
        n_delta = lake["read"](f"{lake['config'].GOLD_ROOT}/{t}").count()
        n_pg = (lake["spark"].read.format("jdbc").options(**opts)
                .option("query", f"SELECT COUNT(*) AS n FROM public.gold_{t}").load().first()["n"])
        assert n_pg == n_delta, t


def test_inventaire_documente_present():
    assert (ROOT / "docs" / "data" / "inventory" / "bts_files_inventory.csv").exists() or \
           (ROOT / "docs" / "data" / "inventory" / "bts_columns_inventory.csv").exists()
