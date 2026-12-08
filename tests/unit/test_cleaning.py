"""Tests du module de nettoyage partage (src/common/cleaning.py) sur des cas limites reels."""
from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from src.common import cleaning as cl
from src.common import flight_schema as fs
from tests.unit.bronze_factory import CANCELLED_EMPTY, bronze_df, row


@pytest.fixture(scope="module")
def result(spark, bts_columns, pseudo_key):
    rows = [
        row("ok"),
        row("annule", Flight_Number_Reporting_Airline="1", Cancelled="1.00", CancellationCode="B",
            CRSElapsedTime="", **{c: "" for c in CANCELLED_EMPTY}),
        row("deroute", Flight_Number_Reporting_Airline="2", Diverted="1.00", ArrTime="", ArrDelay="",
            ArrDelayMinutes="", ArrDel15="", ActualElapsedTime="", AirTime=""),
        row("doublon_ancien", ts="2026-12-06 10:00:00", source_file="s3a://l/old.zip"),
        row("sans_compagnie", Flight_Number_Reporting_Airline="5", Reporting_Airline=""),
        row("sans_numero", Flight_Number_Reporting_Airline=""),
        row("indicateur_decimal", Flight_Number_Reporting_Airline="6", Cancelled="1.50"),
        row("hors_periode", Flight_Number_Reporting_Airline="7", FlightDate="2019-12-31", Year="2019",
            Month="12", DayofMonth="31", Quarter="4"),
        row("annee_incoherente", Flight_Number_Reporting_Airline="8", Year="2023"),
        row("crs_2400", Flight_Number_Reporting_Airline="9", CRSDepTime="2400"),
        row("arr_2460", Flight_Number_Reporting_Airline="10", ArrTime="2460"),
        row("arrdelay_vide", Flight_Number_Reporting_Airline="11", ArrDelay=""),
        row("cible_fausse", Flight_Number_Reporting_Airline="12", ArrDelay="20.00", ArrDel15="0.00"),
        row("annule_et_deroute", Flight_Number_Reporting_Airline="13", Cancelled="1.00", Diverted="1.00"),
        row("sans_immat", Flight_Number_Reporting_Airline="14", Tail_Number=""),
    ]
    bronze = bronze_df(spark, bts_columns, rows)
    cases = bronze.select("_case", F.col("Flight_Number_Reporting_Airline").alias("fn"),
                          F.col("_source_file").alias("sf"))
    df = cl.add_duplicate_flag(cl.add_validation(cl.to_silver_columns(bronze, pseudo_key)))
    silver, quarantine = cl.split_silver_quarantine(df)
    joined = (df.select(F.col("_raw.Flight_Number_Reporting_Airline").alias("fn"), F.col("_source_file").alias("sf"),
                        "_reject_reasons", "_warn_reasons", "flight_id", "tail_number_hash", "crs_elapsed_time_min")
              .join(cases, ["fn", "sf"]))
    by_case = {r["_case"]: r for r in joined.collect()}
    return {"df": df, "silver": silver, "quarantine": quarantine, "cases": by_case, "n": len(rows)}


def reasons(result, case, col="_reject_reasons"):
    return {r.split(":")[0] for r in result["cases"][case][col]}


def test_aucune_ligne_perdue(result):
    assert result["silver"].count() + result["quarantine"].count() == result["n"]


def test_colonnes_et_types_silver(result):
    s = result["silver"]
    assert s.columns == [f.name for f in fs.SILVER_FIELDS]
    types = dict(s.dtypes)
    assert types["flight_date"] == "date" and types["cancelled"] == "int"
    assert types["arr_delay_min"] == "double" and types["crs_dep_time"] == "string"


@pytest.mark.parametrize("case", ["ok", "annule", "deroute", "crs_2400", "sans_immat", "arr_2460",
                                  "arrdelay_vide", "cible_fausse"])
def test_lignes_valides_en_silver(result, case):
    assert reasons(result, case) == set()


@pytest.mark.parametrize("case,rule", [
    ("sans_compagnie", "R01"), ("sans_numero", "R01"), ("indicateur_decimal", "R00"),
    ("hors_periode", "R03"), ("annee_incoherente", "R04"), ("annule_et_deroute", "R09"),
    ("doublon_ancien", "R02"),
])
def test_lignes_invalides_en_quarantaine(result, case, rule):
    assert rule in reasons(result, case)


@pytest.mark.parametrize("case,rule", [("arr_2460", "R10"), ("arrdelay_vide", "R12"), ("cible_fausse", "R13")])
def test_avertissements(result, case, rule):
    assert rule in reasons(result, case, "_warn_reasons")


def test_doublon_garde_la_ligne_la_plus_recente(result):
    assert reasons(result, "ok") == set()                # ingeree le 07/12 : gardee
    assert "R02" in reasons(result, "doublon_ancien")    # ingeree le 06/12 : quarantaine


def test_vol_annule_sans_duree_prevue_reste_valide(result):
    """Correction B de la 5.2 : crs_elapsed_time_min facultatif."""
    assert result["cases"]["annule"]["crs_elapsed_time_min"] is None
    assert reasons(result, "annule") == set()


def test_flight_id_spark_egal_python(result):
    fid = result["cases"]["ok"]["flight_id"]
    assert fid == fs.flight_id_py("2024-01-08", "9E", 4801, "LGA", "OMA", "0856")


def test_immatriculation_pseudonymisee(result):
    h = result["cases"]["ok"]["tail_number_hash"]
    assert h is not None and len(h) == 64 and "N485PX" not in h
    assert result["cases"]["sans_immat"]["tail_number_hash"] is None
