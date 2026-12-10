"""Constantes partagees par les modules ML (cible, tables Gold, MLflow)."""
from __future__ import annotations

from src.common import config

# --- Cible et perimetre (fiche + guide M3, valide avec M1) ---
TARGET = "arr_del15"                    # 1 si retard a l'arrivee >= 15 min
TRAIN_YEARS = [2022, 2023, 2024]        # entrainement (validation chronologique)
TEST_YEAR = 2025                        # test final
ML_YEARS = TRAIN_YEARS + [TEST_YEAR]    # perimetre de gold/ml_features

# --- Tables Gold produites par M3 ---
FEATURES_TABLE = f"{config.GOLD_ROOT}/ml_features"
PREDICTIONS_TABLE = f"{config.GOLD_ROOT}/predictions"
PG_PREDICTIONS_TABLE = "public.gold_predictions"

# --- MLflow ---
EXPERIMENT_NAME = "flightdelay-arr-delay"
MODEL_NAME = "flightdelay-arr-delay"
MODEL_STAGE = "Production"
# URL du serveur MLflow (service du compose ml-dev) ; a defaut, magasin local
# ./mlruns dans le conteneur (non partage, pratique pour un test rapide).
DEFAULT_TRACKING_URI = "file:///workspace/mlruns"


def tracking_uri() -> str:
    import os
    return os.getenv("MLFLOW_TRACKING_URI") or DEFAULT_TRACKING_URI
