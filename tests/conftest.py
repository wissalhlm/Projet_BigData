"""Fixtures communes : une SparkSession locale (sans MinIO ni Delta) pour les tests unitaires."""
from __future__ import annotations

import csv
import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = ROOT / "docs" / "data" / "inventory" / "bts_columns_inventory.csv"


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("tests-unitaires")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def bts_columns() -> list[str]:
    """Les 109 colonnes nommees des VRAIS fichiers BTS (inventaire de l'etape 1)."""
    with INVENTORY.open(encoding="utf-8") as f:
        return [r["column"] for r in csv.DictReader(f) if r["column"] != "<sans_nom>"]


@pytest.fixture(scope="session")
def pseudo_key() -> str:
    return os.getenv("PSEUDO_KEY") or "cle-de-test-unitaire"
