# Docker Compose unifié – environnement commun

> **Statut : proposition (branche `integration`), préparée par Samia (M1).**
> Selon la fiche, le Docker Compose commun est la responsabilité de **Hajar (M2)** : elle doit
> valider ce fichier avant le merge dans `main`. Les anciens environnements
> (`infrastructure/docker/batch-dev`, `infrastructure/docker/ml-dev`, `infra/`) restent en place
> jusqu'à cette validation.

## 1. Principe

Un seul `docker-compose.yml` à la racine du dépôt, un seul fichier `.env` à la racine.

- **Un seul MinIO** (Data Lake : buckets `flightdelay-landing` et `flightdelay-lake`).
- **Un seul PostgreSQL** avec 3 bases : `flightdelay` (tables Gold), `superset`, `airflow`.
- **Une seule image Spark** `flightdelay/spark-platform:3.5.8-delta3.3.2` : Spark 3.5.8, Delta 3.3.2,
  S3A, pilote JDBC PostgreSQL, Great Expectations, **connecteur Kafka** et **dépendances ML** (mlflow 2.19.0).
  Elle est utilisée par `spark-batch` (batch + ML) et par `spark-streaming`.
- Les services sont rangés dans des **profils** :

| Profil | Services | Membre | Interfaces |
|---|---|---|---|
| *(toujours)* | `minio`, `postgres` | commun | MinIO http://localhost:9001 · PostgreSQL `localhost:5433` |
| `batch` | `spark-batch`, `superset` | Samia | Spark http://localhost:4040 · Superset http://localhost:8088 |
| `streaming` | `kafka`, `kafka-ui`, `spark-streaming`, `grafana` | Hajar | Kafka `localhost:9092` · Kafka UI http://localhost:8080 · Spark http://localhost:4041 · Grafana http://localhost:3000 |
| `ml` | `spark-batch`, `mlflow`, `airflow` | Wissal | MLflow http://localhost:5000 · Airflow http://localhost:8090 |
| `portal` | `portal` (Streamlit, lecture seule sur PostgreSQL) | commun | Portail http://localhost:8501 |

Aucun port n'est publié deux fois : tous les profils peuvent tourner ensemble.

## 2. Démarrage (PowerShell, racine du dépôt)

```powershell
# 1. Fichier .env a la racine (jamais commite)
Copy-Item .env.example .env
notepad .env          # changer TOUS les mots de passe ; COMPOSE_PROFILES = profils par defaut

# 2. Construire l'image Spark commune puis demarrer
docker compose build spark-batch
docker compose up -d                                  # profils de COMPOSE_PROFILES
docker compose --profile batch --profile ml up -d     # ou choisir les profils
docker compose ps
```

Commandes Spark :

```powershell
docker compose exec spark-batch python -m src.batch.run_batch --years 2025 --dry-run
docker compose exec spark-batch python -m src.ml.run_ml --dry-run
docker compose exec spark-streaming python -m src.streaming.spark_pipeline
```

⚠️ **Ne jamais lancer `docker compose down -v`** : `-v` supprime les volumes (Data Lake, PostgreSQL).

## 3. Reprise des données existantes

Les volumes gardent les noms des anciens environnements (`flightdelay-batch-dev_minio-data`,
`flightdelay-batch-dev_pg-data`, `flightdelay-batch-dev_mlflow-data`, `flightdelay-batch-dev_airflow-data`) :
le Data Lake (Bronze, Silver, Gold), les tables PostgreSQL, Superset, MLflow et Airflow déjà créés sont
**réutilisés sans rien recharger**. Au premier démarrage, Docker Compose peut afficher un avertissement
« volume already exists but was created for project flightdelay-batch-dev » : il est normal.

Avant le premier démarrage, arrêter l'ancien environnement **sans `-v`** (sinon les ports 9000, 9001, 5433… sont déjà pris) :

```powershell
docker compose -f infrastructure/docker/batch-dev/docker-compose.yml --env-file infrastructure/docker/batch-dev/.env down
```

**Base `airflow` sur un volume PostgreSQL déjà existant** : les scripts de
`infrastructure/docker/postgres-init/` ne s'exécutent qu'au **premier** démarrage (volume vide).
Si la base `airflow` n'existe pas encore :

```powershell
docker compose exec postgres psql -U <POSTGRES_USER> -d flightdelay -c "CREATE DATABASE airflow;"
```

## 4. Ce qui change par rapport aux anciens environnements

| Point | Avant | Compose unifié |
|---|---|---|
| MinIO | 2 (`chainguard/minio`, `pgsty/silo`) | 1 (`chainguard/minio`, celui qui contient le Data Lake) |
| PostgreSQL | 2 (`16.6` port 5433, `15` port 5432) | 1 (`16.6`, port 5433, bases `flightdelay` / `superset` / `airflow`) |
| Spark | image batch 3.5.8 + `apache/spark:3.5.0` master/worker (sans Delta ni S3A) | 1 image 3.5.8 + Delta 3.3.2 + Kafka, en mode local dans `spark-batch` et `spark-streaming` |
| Image ML | 2ᵉ build `FROM flightdelay/spark-batch` (ml-dev) | étape `platform` du même Dockerfile, un seul build |
| Kafka | listener `kafka:9092` seulement | `kafka:9092` (conteneurs) **et** `localhost:9092` (producteurs Windows) ; topics conservés (volume) |
| Versions | `kafka-ui:latest`, `grafana:latest` | `kafka-ui:v0.7.2`, `grafana:12.0.0` |
| Secrets | mot de passe Grafana `admin` écrit dans le compose | tous les secrets dans `.env` |

## 5. Adaptations nécessaires dans le code streaming (Hajar – M2)

Le compose fournit tout ce qu'il faut, mais les scripts `src/streaming/*.py` contiennent des valeurs
**écrites en dur** qui ne correspondent pas à l'environnement commun. À adapter par Hajar :

1. **Identifiants MinIO et PostgreSQL** (`minioadmin` / `minioadmin123`, `admin` / `admin123`) → les lire
   dans les variables d'environnement, comme l'exige la fiche (section 5) : `S3_ENDPOINT`, `S3_ACCESS_KEY`,
   `S3_SECRET_KEY`, `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`
   (déjà définies dans le conteneur `spark-streaming`). Le plus simple : `from src.common.spark_session import get_spark`.
2. **Chemins** : buckets `s3a://bronze/…`, `s3a://silver/…`, `s3a://gold/…` → `s3a://flightdelay-lake/bronze/…`,
   `…/silver/…`, `…/gold/…` (constantes de `src/common/config.py`), checkpoints compris.
3. **PostgreSQL** : `jdbc:postgresql://postgres:5432/postgres` → base **`flightdelay`** (table `gold_flights_live`).
4. **`spark_bronze.py`** : supprimer `spark.jars.packages` (`delta-core_2.12:2.4.0` n'est pas compatible avec
   Spark 3.5 ; Delta, Kafka et S3A sont déjà dans l'image).
5. **Table du flux vérifiée par Airflow** : la tâche `check_stream` lit `STREAM_GOLD_TABLE`
   (défaut `s3a://flightdelay-lake/gold/flights_stream`) ; à aligner avec la table Gold réelle du flux
   (une colonne d'horodatage `ingestion_ts` / `_ingestion_ts` est attendue).
6. **Producteurs** (`producer_opensky.py`, `producer_metar.py`) : aucune modification, ils tournent sous Windows
   et se connectent à `localhost:9092`.
7. **Scoring temps réel** (`spark_ml_stream.py`, `producer_bts_mock.py`, `create_temp_model.py`) : mêmes adaptations ;
   écarts détaillés dans `docs/handover/contrat_predictions_temps_reel.md`, section 3.
8. **Grafana** : recréer la source de données PostgreSQL : hôte `postgres:5432`, base `flightdelay`,
   utilisateur `POSTGRES_USER`.

## 6. Points à valider par l'équipe

- **Hajar** : suppression de `spark-master` / `spark-worker` (remplacés par `spark-streaming` en mode local),
  versions de Kafka UI et Grafana, adaptations de la section 5, Kafka Connect (prévu par la fiche, absent des composes actuels).
- **Wissal** : construction de l'image ML dans l'étape `platform` (même `requirements-ml.txt`), volumes MLflow/Airflow repris.
- Après validation : supprimer `infra/docker-compose.yml` et garder (ou supprimer) `batch-dev` / `ml-dev`.
