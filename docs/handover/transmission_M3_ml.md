# Transmission Membre 3 → équipe : Machine Learning et Orchestration

Auteur : Wissal Halimi (Membre 3 — ML et Orchestration) · Branche : `develop/wissal`
Statut : **première version fonctionnelle** — code testé unitairement (7 tests,
chaîne complète features → pipeline → prédiction → métriques sur données
synthétiques). Le passage à l'échelle (38 M vols) se fait dans le conteneur.

## 1. Ce qui est livré

| Élément | Emplacement | Contenu |
|---|---|---|
| Cible et features | `src/ml/features/build_features.py`, `src/ml/spec.py` | Cible `arr_del15` ; 10 features numériques + 5 catégorielles + 2 dérivées (`dep_hour`, `arr_hour`) ; **aucune colonne post-départ** (vérifié par test) |
| Table features | `s3a://flightdelay-lake/gold/ml_features` (Delta, partition `year`) | 2022–2025 par défaut, vol = 1 ligne, cible non nulle uniquement |
| Validation cible | `src/ml/target/build_target.py` | Rapport lecture seule : cohérence `arr_del15` ↔ `arr_delay_min`, taux par année |
| Entraînement | `src/ml/training/train_model.py` | LR + GBT (Spark MLlib), poids par classe, échantillon configurable, split 2022-24 / 2025, un run MLflow par modèle |
| Évaluation | `src/ml/evaluation/evaluate_model.py` | AUC, AUPR, précision, rappel, F1 (classe positive), exactitude — sur 2025 |
| Registre | `src/ml/model_registry/register_model.py` | Meilleur run → `models:/flightdelay-arr-delay/Production` |
| Prédictions | `src/ml/prediction/predict.py` | `gold/predictions` (Delta) + export `public.gold_predictions` (PostgreSQL) |
| Orchestrateur ML | `src/ml/run_ml.py` | `features → train → register → predict`, comme `run_batch.py` |
| DAG Airflow | `orchestration/dags/flightdelay_pipeline.py` | download → landing → batch → tests → features → train/register → predict → check_stream |
| Infra ML dev | `infrastructure/docker/ml-dev/` | compose **d'extension** de batch-dev : services `mlflow` + `airflow`, image spark-ml |
| Dashboard | `dashboards/superset/prediction_des_retards.zip` | 8 charts sur `gold_predictions` (généré par `scripts/superset/build_predictions_dashboard.py`) |
| Scripts | `scripts/bts/download_bts.py`, `scripts/checks/check_stream.py` | équivalent Python du .ps1 (pour le conteneur) ; fraîcheur du flux |

## 2. Décisions M3 (à valider en équipe)

| Décision | Choix | Alternative possible |
|---|---|---|
| Cible | `arr_del15` (confirmé : = `arr_delay_min >= 15` sur 100 % des lignes renseignées) | — |
| Features | 15 retenues parmi les 25 candidates | ajouter `tail_number_hash` (cardinalité : vectoriser autrement), `origin_state`/`dest_state`, taux historiques par aéroport/compagnie **calculés sur le train uniquement** (target encoding — prochaine itération possible) |
| Features exclues | `flight_date`, `year`, `quarter`, `crs_dep_time`, `crs_arr_time`, villes/états, `tail_number_hash` | voir justification dans `build_features.py` |
| Échantillon train | 5 % (~1 M vols), `--sample-fraction` | monter à 0.1–0.2 si la RAM le permet |
| Pondération classes | `weightCol` équilibré (≈ 19 % de positifs) | sous-échantillonnage des négatifs |
| Modèles | LR (maxIter 100) + GBT (20 itérations, profondeur 5) | grille d'hyperparamètres MLflow |
| Sélection modèle | meilleure métrique `f1` (ou `--select-by auc`) sur 2025 | — |
| MLflow | serveur `ghcr.io/mlflow/mlflow:v2.19.0`, SQLite + artefacts locaux | artefacts sur MinIO (`s3://flightdelay-lake/mlflow`) |
| Airflow | `apache/airflow:2.10.5`, `airflow standalone`, tâches = `docker exec spark-batch` | exécuter Spark dans le conteneur Airflow (non retenu : dépendances) |

## 3. Commandes (PowerShell)

```powershell
function dml { docker compose -f infrastructure/docker/batch-dev/docker-compose.yml `
    -f infrastructure/docker/ml-dev/docker-compose.yml `
    --env-file infrastructure/docker/batch-dev/.env @args }

# 1) environnement (voir infrastructure/docker/ml-dev/README.md)
dml build spark-batch ; dml up -d --build

# 2) cible puis features (toutes les annees ML, une fois)
dml exec spark-batch python -m src.ml.target.build_target --years 2022 2023 2024 2025
dml exec spark-batch python -m src.ml.run_ml --steps features

# 3) entrainement + registre + predictions
dml exec spark-batch python -m src.ml.run_ml --steps train register predict --sample-fraction 0.05

# 4) UI : MLflow http://localhost:5000 - Airflow http://localhost:8090 (admin/admin)
#    Superset : importer dashboards/superset/prediction_des_retards.zip
```

## 4. Reste à faire (avec l'équipe)

- **Samia (M1)** : valider les choix de features (section 2) ; la table
  `gold/ml_features` et `gold/predictions` peuvent être ajoutées au catalogue.
- **Tous** : premier run complet de bout en bout sur le PC (estimation :
  features ~30–60 min, train ~1–2 h selon échantillon, predict ~30 min,
  export PG ~15 min).

## 5. Interface avec M2 (Hajar) — contrat modèle

### Ce que M3 fournit à M2

- **Modèle** : `models:/flightdelay-arr-delay/Production` (v1 = GBT,
  F1=0.4061, AUC=0.6473). Tracking URI : `http://mlflow:5000` (réseau docker)
  ou `http://localhost:5000` depuis Windows.
- **Le modèle embarque tout le pipeline** (5 StringIndexer + Imputer +
  VectorAssembler + GBT) : `mlflow.spark.load_model(uri).transform(df)` suffit,
  aucun encodage à refaire côté streaming.
- **Chargement** : `MLFLOW_TRACKING_URI=http://mlflow:5000` puis
  `mlflow.spark.load_model("models:/flightdelay-arr-delay/Production")` ;
  pour du scoring micro-batch, `mlflow.pyfunc.spark_udf` est possible
  (jar `org.mlflow:mlflow-spark_2.12:2.19.0`).
- **Colonnes d'entrée requises** (noms exacts, alignés sur `silver/bts_flights`) :
  `carrier_code, origin, dest, dep_time_block, arr_time_block, month,
  day_of_month, day_of_week, distance_miles, distance_group,
  crs_elapsed_time_min, flight_number, carrier_dot_id, crs_dep_time,
  crs_arr_time` (+ identifiants `flight_id, flight_date, year` pour le suivi).
- **Features dérivées à calculer** : `dep_hour`, `arr_hour` extraits de
  `crs_dep_time`/`crs_arr_time` (format hhmm ; `'2400'` → 0) — logique dans
  `src/ml/features/build_features.py::hhmm_hour`.
- **Sortie** : `transform` ajoute `prediction` (0/1), `probability`
  (VectorUDT — extraire `v[1]` via UDF, voir `add_prediction_columns` dans
  `src/ml/evaluation/evaluate_model.py` → `prob_1` + `prediction` int).
- **Biais connu** : le poids de classe à l'entraînement (~19 % de positifs)
  tire les probabilités vers le haut (taux prédit ~42 % vs réel ~19 %) —
  la classification reste correcte, interpréter `prob_1` avec prudence.

### Ce que M3 attend de M2

- **Chemin Delta de la table Gold du flux** → paramètre `stream_table` du
  DAG (`check_stream`) et base pour alimenter les features en continu.
- **Schéma Silver/stream aligné** : mêmes noms et types de colonnes que
  `silver/bts_flights` pour les champs ci-dessus.
- **Décision d'équipe** : où écrire les prédictions du flux
  (`gold/predictions` à part ? table dédiée stream ?).
- **`PSEUDO_KEY`** : utiliser la même clé que Samia (déjà partagée) pour que
  `tail_number_hash` soit cohérent entre batch et streaming.

## 6. Points de vigilance

- `gold/ml_features` est **reconstruite par partition annuelle**
  (`replaceWhere`) : `--years 2026` ajoute/remplace seulement 2026.
- Le test 2025 est utilisé à la fois pour comparer LR/GBT et rapporter les
  métriques — classer les modèles sur 2025 reste un léger optimisme ;
  acceptable pour le projet, à mentionner dans le rapport.
- `predicted_at` et `_gold_ts` : l'export PostgreSQL vide et recharge
  `gold_predictions` (TRUNCATE) comme les tables Gold du cube.
