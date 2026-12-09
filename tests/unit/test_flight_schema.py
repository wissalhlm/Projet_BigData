"""Tests du schema commun (src/common/flight_schema.py)."""
from src.common import flight_schema as fs


def test_noms_silver_uniques():
    names = [f.name for f in fs.SILVER_FIELDS]
    assert len(names) == len(set(names))


def test_aucune_colonne_imaginaire(bts_columns):
    """Chaque colonne source existe vraiment dans les fichiers BTS (ou est une colonne technique du Bronze)."""
    techniques = {"_source", "_source_file", "_ingestion_ts"}
    absentes = [f.source for f in fs.SILVER_FIELDS if f.source and f.source not in set(bts_columns) | techniques]
    assert absentes == []


def test_features_et_colonnes_apres_depart_disjointes():
    assert not set(fs.FEATURE_CANDIDATES) & set(fs.POST_DEPARTURE_FIELDS)
    assert fs.TARGET in fs.POST_DEPARTURE_FIELDS          # la cible n'est jamais une feature
    assert "flight_id" not in fs.FEATURE_CANDIDATES


def test_composants_flight_id_obligatoires():
    for c in fs.FLIGHT_ID_COMPONENTS:
        assert c in fs.REQUIRED_FIELDS


def test_flight_id_valeur_de_reference():
    """Valeur verifiee sur le vrai Bronze (etape 5.1)."""
    assert fs.flight_id_py("2024-01-08", "9E", 4801, "LGA", "OMA", "0856").startswith("86f872ea9ccdec68")


def test_flight_id_normalise_les_formats():
    ref = fs.flight_id_py("2024-01-08", "9E", 4801, "LGA", "OMA", "0856")
    assert fs.flight_id_py("2024-01-08", " 9e ", "04801", "lga", "oma", "856") == ref


def test_heures_2400_valides_et_2460_invalides():
    import re
    assert re.match(fs.CRS_HHMM_REGEX, "2400")       # correction v0.2 (test 6 ans)
    assert re.match(fs.HHMM_REGEX, "0001")
    assert not re.match(fs.HHMM_REGEX, "2460")
    assert not re.match(fs.HHMM_REGEX, "2401")


def test_struct_spark(spark):
    assert len(fs.silver_struct().fields) == len(fs.SILVER_FIELDS)
