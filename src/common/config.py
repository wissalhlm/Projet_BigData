"""
Configuration commune du Data Lake (chemins MinIO / Delta).

Toutes les adresses de stockage du projet sont definies ICI et nulle part ailleurs.
Les autres modules importent ces constantes au lieu d'ecrire des chemins en dur.
"""
from __future__ import annotations

import os

# --- Connexion S3 (MinIO) : lue dans les variables d'environnement du conteneur ---
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "")

# --- Pseudonymisation (fiche, section 5) : cle secrete, jamais dans Git ---
PSEUDO_KEY = os.getenv("PSEUDO_KEY", "")

# --- Buckets ---
# landing : fichiers sources ORIGINAUX, jamais modifies (zips BTS)
# lake    : tables Delta des couches bronze / silver / gold
LANDING_BUCKET = "flightdelay-landing"
LAKE_BUCKET = "flightdelay-lake"
BUCKETS = [LANDING_BUCKET, LAKE_BUCKET]

LANDING_ROOT = f"s3a://{LANDING_BUCKET}"
LAKE_ROOT = f"s3a://{LAKE_BUCKET}"

# --- Chemins des couches (proposition, a valider en equipe) ---
BTS_LANDING = f"{LANDING_ROOT}/bts"
BRONZE_ROOT = f"{LAKE_ROOT}/bronze"
SILVER_ROOT = f"{LAKE_ROOT}/silver"
GOLD_ROOT = f"{LAKE_ROOT}/gold"
