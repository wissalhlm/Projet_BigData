# Environnement ML + orchestration (Membre 3 — Wissal)

Ajoute à l'environnement batch de Samia : **MLflow** (suivi d'expériences +
registre de modèles) et **Airflow** (orchestrateur du pipeline).

Ce dossier ne contient **pas** d'infrastructure propre : il **étend**
`infrastructure/docker/batch-dev/docker-compose.yml` (deux fichiers `-f`).

| Service | Rôle | URL |
|---|---|---|
| `spark-batch` | idem batch-dev + `mlflow` Python + `MLFLOW_TRACKING_URI` | Spark UI : http://localhost:4040 |
| `mlflow` | Serveur MLflow (SQLite + artefacts), registre de modèles | http://localhost:5000 |
| `airflow` | Orchestrateur (DAG `flightdelay_pipeline`) | http://localhost:8090 |

## Installation (PowerShell, racine du dépôt)

```powershell
# 1. .env commun (identique a batch-dev ; AIRFLOW_ADMIN_* optionnels)
Copy-Item infrastructure\docker\batch-dev\.env.example infrastructure\docker\batch-dev\.env
notepad infrastructure\docker\batch-dev\.env

# 2. alias pratique
function dml { docker compose -f infrastructure/docker/batch-dev/docker-compose.yml `
    -f infrastructure/docker/ml-dev/docker-compose.yml `
    --env-file infrastructure/docker/batch-dev/.env @args }

# 3. image de base PUIS image ML (la base doit exister pour le FROM)
dml build spark-batch        # construit batch-dev -> flightdelay/spark-batch:...
dml up -d --build            # construit spark-ml + airflow, demarre tout
```

Comptes : Airflow `admin` / `admin` (ou `AIRFLOW_ADMIN_USER`/`AIRFLOW_ADMIN_PASSWORD`
dans `.env`) · MLflow sans auth (réseau local) · Min.io : http://localhost:9001.

## Pipeline ML (dans spark-batch)

```powershell
dml exec spark-batch python -m src.ml.target.build_target --years 2022 2023 2024 2025   # verification cible
dml exec spark-batch python -m src.ml.run_ml --steps features                              # gold/ml_features
dml exec spark-batch python -m src.ml.run_ml --steps train register                        # LR+GBT, MLflow
dml exec spark-batch python -m src.ml.run_ml --steps predict                               # gold/predictions + PG
# ou tout en une fois :
dml exec spark-batch python -m src.ml.run_ml --sample-fraction 0.05
dml exec spark-batch python -m src.ml.run_ml --dry-run    # affiche le plan
```

## DAG Airflow

`orchestration/dags/flightdelay_pipeline.py` — schedule le 15 de chaque mois,
déclenchable à la main avec `{"year": 2025, "month": 1}`.

⚠️ **Premier chargement** : le DAG traite un mois à la fois ; les tables
`gold/ml_features` et `gold/predictions` doivent contenir **2022–2025** avant
le premier entraînement → lancer une fois `run_ml --steps features` (toutes
années) puis `--steps train register predict` manuellement.

La tâche `check_stream` lit `STREAM_GOLD_TABLE` (paramètre `stream_table`,
défaut `s3a://flightdelay-lake/gold/flights_stream`) : **à aligner avec la
table Gold réelle du streaming de Hajar**.

## Limites connues

- MLflow : artefacts locaux dans le volume `mlflow-data` (pas MinIO) — suffisant
  pour le projet ; un artefact store S3 peut être branché plus tard.
- `mlflow.spark.log_model` nécessite le flavor spark (dans `requirements-ml.txt`) ;
  pour l'utiliser **dans le streaming** (Hajar), ajouter le jar
  `org.mlflow:mlflow-spark_2.12:2.19.0` au `spark.jars.packages` et charger via
  `mlflow.pyfunc.spark_udf` avec `models:/flightdelay-arr-delay/Production`.
