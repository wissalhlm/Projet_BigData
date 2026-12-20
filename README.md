# ✈️ FlightDelay Analytics

### Plateforme Big Data d'analyse et de prédiction des retards aériens

---

## 1. Présentation du projet

FlightDelay Analytics est une plateforme Big Data d'aide à la décision qui analyse l'historique des retards aériens et prédit le risque de retard à l'arrivée.

Elle combine **38,3 millions de vols intérieurs américains** (BTS, 2020–2025) et des **données aériennes en temps réel** (positions des avions, météo des aéroports) pour aider les compagnies aériennes et les gestionnaires d'aéroports à anticiper les perturbations.

| Indicateur | Valeur |
|---|---|
| Vols traités (Silver) | **38 341 454** (+ 1 ligne en quarantaine) |
| Fichiers sources | 72 fichiers BTS mensuels – 1,92 Go compressés, 17,30 Go de CSV |
| Taux de retard (arrivée ≥ 15 min) | **19,2 %** |
| Retard moyen à l'arrivée | 5,2 min |
| Taux d'annulation | 2,22 % |
| Contrôles qualité critiques | 49 / 49 réussis pour chacune des 6 années |
| Modèle en production (GBT) sur 2025 | **F1 = 0,406**, AUC = 0,647 |

## 2. Problématique métier

Les retards aériens dépendent de la météo, de la congestion des aéroports, des opérations des compagnies et de l'effet boule de neige des vols précédents.

Le projet a pour objectifs de :
- analyser les performances des vols par compagnie, aéroport, trajet et période ;
- identifier les facteurs associés aux retards ;
- prédire les arrivées en retard d'**au moins 15 minutes**, uniquement à partir d'informations connues avant le départ ;
- suivre le trafic aérien et la météo en temps réel ;
- fournir des tableaux de bord analytiques et un suivi temps réel.

## 3. Sources de données

| Source | Topic Kafka / format | Données | Usage |
|---|---|---|---|
| BTS – On-Time Performance | CSV mensuels, 2020–2025 | Vols, compagnies, aéroports, horaires, retards, causes | Traitement batch, analyses, entraînement du modèle |
| Rejeu des vols BTS | `flight-events` | Vols envoyés un par un (horloge simulée) | Prédiction en continu (simulation contrôlée) |
| OpenSky Network | `aircraft-states` | Positions, altitude, vitesse des avions | Suivi du trafic en temps réel |
| Aviation Weather Center (METAR) | `weather-metar` | Observations météo des aéroports | Suivi de la météo en temps réel |

## 4. Architecture

La plateforme suit une **architecture Lambda** organisée en **lakehouse Medallion** sur Delta Lake.

![Architecture globale](docs/architecture/architecture_globale.png)

- **Couche batch** – Spark traite tout l'historique BTS (source de vérité).
- **Couche speed** – Kafka et Spark Structured Streaming traitent les événements en direct, en micro-batchs.
- **Couche de restitution** – les tables Gold de Delta Lake (MinIO) sont exportées vers PostgreSQL pour Superset, Grafana et le portail.

| Couche | Contenu |
|---|---|
| **Landing** | Archives ZIP BTS d'origine, empreinte SHA-256 vérifiée |
| **Bronze** | Données brutes telles que reçues, avec horodatage d'ingestion et fichier source |
| **Silver** | 52 colonnes typées, identifiant unique `flight_id`, immatriculation pseudonymisée, 16 règles de validation, quarantaine |
| **Gold** | Cube analytique et 4 vues (compagnie, aéroport, trajet, période), features du modèle, prédictions |

## 5. Machine learning

- **Cible :** `arr_del15`, qui vaut 1 si le vol arrive avec au moins 15 minutes de retard.
- **Variables :** 15 variables connues avant le départ (compagnie, aéroports, tranche horaire, jour, mois, distance, durée prévue…) et 2 heures dérivées. Les colonnes connues seulement après le vol sont exclues, ce que vérifie un test unitaire.
- **Modèles :** régression logistique et Gradient-Boosted Trees (Spark MLlib), comparés dans MLflow.
- **Validation chronologique :** entraînement sur **2022–2024**, test sur **2025**. Les années 2020–2021 (période COVID) sont exclues de l'entraînement.
- **Résultat :** le GBT est enregistré dans MLflow sous le nom `flightdelay-arr-delay`, version 1 (Production), avec un F1 de 0,406 et une AUC de 0,647.
- Le modèle privilégie le rappel : il annonce environ 42 % de vols en retard, contre environ 19 % en réalité. C'est un **indicateur de risque**, pas une certitude.

## 6. Technologies

| Domaine | Outils (versions) |
|---|---|
| Traitement | Apache Spark 3.5.8 (PySpark, Spark SQL, Structured Streaming, MLlib) |
| Stockage | Delta Lake 3.3.2 · MinIO (S3) · PostgreSQL 16.6 |
| Streaming | Apache Kafka 3.7.0 (KRaft) · Kafka UI · *Kafka Connect (prévu)* |
| Qualité des données | Great Expectations 1.25.0 |
| Orchestration et suivi des modèles | Apache Airflow 2.10.5 · MLflow 2.19.0 |
| Visualisation | Apache Superset 6.1.0 · Grafana 12.0.0 · Streamlit 1.68.0 (portail) |
| Infrastructure | Docker Compose (un seul environnement commun) |

## 7. Démarrage rapide

**Prérequis :** Docker Desktop (au moins 8 Go de RAM pour Docker et 15 Go d'espace disque libre), Git, PowerShell ou un terminal.

```powershell
# 1. Configuration (ne jamais committer le fichier .env)
Copy-Item .env.example .env      # puis changer tous les mots de passe dans .env

# 2. Construire l'image Spark commune, puis démarrer les services
docker compose build spark-batch
docker compose --profile batch --profile portal up -d
docker compose ps
```

Les services sont regroupés en **profils**. MinIO et PostgreSQL démarrent toujours :

| Profil | Services | Interfaces |
|---|---|---|
| *(toujours)* | `minio`, `postgres` | Console MinIO http://localhost:9001 · PostgreSQL `localhost:5433` |
| `batch` | `spark-batch`, `superset` | Interface Spark http://localhost:4040 · Superset http://localhost:8088 |
| `streaming` | `kafka`, `kafka-ui`, `spark-streaming`, `grafana` | Kafka UI http://localhost:8080 · Grafana http://localhost:3000 |
| `ml` | `spark-batch`, `mlflow`, `airflow` | MLflow http://localhost:5000 · Airflow http://localhost:8090 |
| `portal` | `portal` | Portail http://localhost:8501 |

> ⚠️ Ne jamais lancer `docker compose down -v` : l'option `-v` supprime les volumes (Data Lake, PostgreSQL).
> Guide complet : [`docs/architecture/docker_compose_unifie.md`](docs/architecture/docker_compose_unifie.md).

## 8. Lancer les pipelines

```powershell
# Batch : stage -> bronze -> silver -> quality -> gold -> export (--dry-run pour afficher le plan)
docker compose exec spark-batch python -m src.batch.run_batch --years 2025 --dry-run

# Machine learning : features -> train -> register -> predict
docker compose exec spark-batch python -m src.ml.run_ml --dry-run

# Tests (tests unitaires + 14 tests d'intégration sur le Data Lake complet)
docker compose exec spark-batch python -m pytest tests/unit -q
docker compose exec spark-batch python -m pytest -m integration -q
```

Airflow orchestre toute la chaîne avec le DAG `flightdelay_pipeline` :
download → landing → batch → tests → features → train/register → predict → check_stream.

## 9. Tableaux de bord et portail

- **Superset – « Performance des vols »** : indicateurs clés, évolution mensuelle, compagnies, aéroports, trajets, carte de chaleur jour × heure, causes des retards.
- **Superset – « Prédiction des retards »** : prédictions du modèle.
- **Grafana** : suivi en temps réel du flux (positions des avions).
- **Portail Streamlit**, en lecture seule sur PostgreSQL, organisé en deux espaces :
  - *Espace décideur* : chiffres clés, analyse historique avec filtres, recherche de vols à risque, tableau des départs en temps réel ;
  - *Coulisses du projet* : architecture, pipeline de données, qualité, gouvernance, supervision des services, équipe.

## 10. Structure du dépôt

```text
Projet_BigData/
├── dashboards/superset/        # Exports des dashboards Superset
├── docs/
│   ├── architecture/           # Guide du Docker Compose unifié, versions, schéma d'architecture
│   ├── data/                   # Catalogue de données, schéma Silver, inventaire BTS
│   ├── handover/               # Notes de transmission entre membres, contrat des prédictions temps réel
│   └── quality/                # Rapports Great Expectations
├── infra/                      # Ancien environnement streaming (conservé jusqu'à validation)
├── infrastructure/docker/      # Image Spark (batch-dev), image ML (ml-dev), scripts d'initialisation PostgreSQL
├── notebooks/                  # Exploration des données BTS
├── orchestration/dags/         # DAG Airflow
├── reports/ml/                 # Rapport du modèle enregistré
├── scripts/                    # Téléchargement, buckets MinIO, vérifications
├── src/
│   ├── batch/                  # Ingestion, Bronze, Silver, Gold, export, run_batch
│   ├── common/                 # Session Spark, configuration, schéma Silver, nettoyage
│   ├── ml/                     # Cible, features, entraînement, évaluation, registre, prédiction
│   ├── portal/                 # Portail Streamlit
│   ├── quality/                # Suites Great Expectations
│   └── streaming/              # Producteurs Kafka, Structured Streaming, scoring temps réel
├── tests/                      # Tests unitaires et d'intégration
├── docker-compose.yml          # Environnement unifié (profils)
└── .env.example                # Modèle de configuration (sans secrets)
```

Les jeux de données volumineux ne sont **jamais** stockés dans Git : ils restent dans MinIO (volumes Docker).

## 11. Documentation

| Document | Contenu |
|---|---|
| [`docs/data/catalog.md`](docs/data/catalog.md) | Catalogue de données, lignage, dictionnaire Gold |
| [`docs/data/silver_schema.md`](docs/data/silver_schema.md) | Schéma Silver et règles de validation |
| [`docs/quality/gx_silver_report.md`](docs/quality/gx_silver_report.md) | Résultats qualité 2020–2025 |
| [`docs/handover/transmission_M1_silver.md`](docs/handover/transmission_M1_silver.md) | Transmission de la partie batch (M1) |
| [`docs/handover/transmission_M3_ml.md`](docs/handover/transmission_M3_ml.md) | Transmission ML et contrat du modèle (M3) |
| [`docs/handover/contrat_predictions_temps_reel.md`](docs/handover/contrat_predictions_temps_reel.md) | Contrat des prédictions temps réel |
| [`docs/architecture/docker_compose_unifie.md`](docs/architecture/docker_compose_unifie.md) | Guide de l'environnement unifié |

## 12. Gouvernance et sécurité

- Aucune donnée personnelle de passager : BTS ne contient que des données opérationnelles de vols.
- Traçabilité : empreinte SHA-256 de chaque fichier source, colonnes d'origine en Bronze, historique Delta, lignage dans le catalogue.
- Minimisation : la couche Silver ne garde que 52 colonnes utiles sur 109.
- Pseudonymisation : l'immatriculation des avions est remplacée par une empreinte SHA-256 salée (`PSEUDO_KEY`).
- Secrets uniquement dans des variables d'environnement (`.env`, jamais commité) ; le portail se connecte en lecture seule.

## 13. État du projet

| Composant | État |
|---|---|
| Pipeline batch (Landing → Bronze → Silver → Gold → PostgreSQL) | ✅ Terminé – 6 années traitées et testées |
| Qualité des données (Great Expectations) | ✅ Terminé |
| Superset « Performance des vols » | ✅ Terminé |
| Modèle ML (GBT, MLflow) et prédictions 2025 | ✅ Terminé |
| Orchestration Airflow | ✅ Terminé |
| Streaming (OpenSky, METAR, Structured Streaming, Grafana) | ✅ Terminé – fonctionne dans l'environnement streaming (`infra/`) |
| Réconciliation batch / streaming (MERGE Delta, `is_provisional`) | ✅ Terminé |
| Scoring temps réel (Kafka → modèle MLflow → PostgreSQL) | ✅ Terminé – avec un producteur de test ; rejeu réel des vols BTS 2025 à brancher |
| Portail Streamlit | ✅ Terminé |
| Docker Compose unifié | ✅ Profils batch et portail validés · scripts streaming à passer sur les identifiants du `.env` |

## 14. Équipe

| Membre | Responsabilité |
|---|---|
| **Samia Jrida** | Data Engineering et traitement batch |
| **Hajar Nabaoui** | Streaming et infrastructure |
| **Wissal Halimi** | Machine learning et orchestration |
