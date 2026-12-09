"""
Suites Great Expectations de la table Silver des vols.               [FICHE] Membre 1

Les attentes sont DERIVEES du schema commun (src/common/flight_schema.py) : un seul endroit
definit les colonnes, les champs obligatoires et les formats.

Deux suites :
  - CRITIQUE : doit reussir a 100 %. Un echec signifie que Silver ne respecte pas son contrat.
  - SURVEILLANCE : signale des valeurs inhabituelles mais reelles (retards de plusieurs jours,
    cible vide sur quelques vols). Un echec n'invalide pas Silver ; il est documente.
"""
from __future__ import annotations

import great_expectations as gx
import great_expectations.expectations as gxe

from src.common import flight_schema as fs

HHMM = fs.HHMM_REGEX


def critical_expectations(expected_rows: int) -> list:
    exps = [
        gxe.ExpectTableColumnsToMatchSet(column_set=[f.name for f in fs.SILVER_FIELDS], exact_match=True),
        gxe.ExpectTableRowCountToEqual(value=expected_rows),
        gxe.ExpectColumnValuesToBeUnique(column="flight_id"),
        gxe.ExpectColumnValueLengthsToEqual(column="flight_id", value=64),
    ]
    exps += [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in fs.REQUIRED_FIELDS]
    exps += [
        gxe.ExpectColumnValuesToBeBetween(column="flight_date", min_value="2020-01-01", max_value="2025-12-31"),
        gxe.ExpectColumnValuesToBeBetween(column="month", min_value=1, max_value=12),
        gxe.ExpectColumnValuesToBeBetween(column="quarter", min_value=1, max_value=4),
        gxe.ExpectColumnValuesToBeBetween(column="day_of_month", min_value=1, max_value=31),
        gxe.ExpectColumnValuesToBeBetween(column="day_of_week", min_value=1, max_value=7),
        gxe.ExpectColumnValuesToMatchRegex(column="crs_dep_time", regex=HHMM),
        gxe.ExpectColumnValuesToMatchRegex(column="crs_arr_time", regex=HHMM),
        gxe.ExpectColumnValuesToMatchRegex(column="origin", regex=r"^[A-Z0-9]{3}$"),
        gxe.ExpectColumnValuesToMatchRegex(column="dest", regex=r"^[A-Z0-9]{3}$"),
        gxe.ExpectColumnValuesToBeInSet(column="cancelled", value_set=[0, 1]),
        gxe.ExpectColumnValuesToBeInSet(column="diverted", value_set=[0, 1]),
        gxe.ExpectColumnValuesToBeInSet(column="arr_del15", value_set=[0, 1]),
        gxe.ExpectColumnValuesToBeInSet(column="dep_del15", value_set=[0, 1]),
        gxe.ExpectColumnValuesToBeInSet(column="cancellation_code", value_set=["A", "B", "C", "D"]),
        gxe.ExpectColumnValuesToBeInSet(column="_source", value_set=["bts"]),
    ]
    return exps


def monitoring_expectations() -> list:
    return [
        gxe.ExpectColumnValuesToBeBetween(column="arr_delay_min", min_value=-180, max_value=4000),
        gxe.ExpectColumnValuesToBeBetween(column="dep_delay_min", min_value=-180, max_value=4000),
        gxe.ExpectColumnValuesToBeBetween(column="distance_miles", min_value=1, max_value=6000),
        gxe.ExpectColumnValuesToBeBetween(column="taxi_out_min", min_value=0, max_value=300),
        gxe.ExpectColumnValuesToBeBetween(column="taxi_in_min", min_value=0, max_value=300),
        gxe.ExpectColumnValuesToMatchRegex(column="dep_time", regex=HHMM),
        gxe.ExpectColumnValuesToMatchRegex(column="arr_time", regex=HHMM),
        # cible ML : vide uniquement pour les vols annules/deroutes (+ quelques trous BTS, regle R12)
        gxe.ExpectColumnValuesToNotBeNull(column="arr_del15", mostly=0.95),
    ]


def build_suite(name: str, expectations: list) -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name=name)
    for e in expectations:
        suite.add_expectation(e)
    return suite
