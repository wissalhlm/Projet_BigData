# ✈️ FlightDelay Analytics

### Big Data Platform for Flight Delay Analysis and Prediction

> Academic Big Data decision-making project – EMSI, 5th year IADO (Group 1), 2026–2027
> Supervised by **Mme Fatima Ezzahra MDARBI**

---

## 1. Project Overview

FlightDelay Analytics is a Big Data decision-support platform that analyses historical flight delays and predicts the risk of arrival delay.

It combines **38.3 million historical US domestic flights** (BTS, 2020–2025) with **real-time aviation data** (aircraft positions, airport weather) to help airlines and airport managers anticipate disruptions.

| Key figure | Value |
|---|---|
| Flights processed (Silver) | **38,341,454** (+ 1 row in quarantine) |
| Source files | 72 monthly BTS files – 1.92 GB zipped, 17.30 GB CSV |
| Delay rate (arrival ≥ 15 min) | **19.2 %** |
| Average arrival delay | 5.2 min |
| Cancellation rate | 2.22 % |
| Critical data-quality checks | 49 / 49 passed for each of the 6 years |
| Production model (GBT) on 2025 | **F1 = 0.406**, AUC = 0.647 |

## 2. Business Problem

Flight delays are driven by weather, airport congestion, airline operations and knock-on effects from earlier flights.

The project aims to:
- analyse historical flight performance by airline, airport, route and period;
- identify the factors associated with delays;
- predict arrivals delayed by **15 minutes or more**, using only information known before departure;
- monitor current air traffic and weather;
- deliver analytical dashboards and real-time monitoring.

## 3. Data Sources

| Source | Kafka topic / format | Data | Usage |
|---|---|---|---|
| BTS – On-Time Performance | Monthly CSV, 2020–2025 | Flights, airlines, airports, schedules, delays, causes | Batch processing, analytics, ML training |
| BTS flight replay | `flight-events` | Flights sent one by one (simulated clock) | Continuous prediction (controlled simulation) |
| OpenSky Network | `aircraft-states` | Aircraft positions, altitude, speed | Real-time traffic monitoring |
| Aviation Weather Center (METAR) | `weather-metar` | Airport weather observations | Real-time weather monitoring |

## 4. Architecture

The platform follows a **Lambda architecture** organised as a **Medallion lakehouse** on Delta Lake.

![Global architecture](docs/architecture/architecture_globale.png)

- **Batch layer** – Spark processes the full BTS history (source of truth).
- **Speed layer** – Kafka + Spark Structured Streaming process live events in micro-batches.
- **Serving layer** – Gold tables in Delta Lake (MinIO), exported to PostgreSQL for Superset, Grafana and the portal.

| Layer | Content |
|---|---|
| **Landing** | Original BTS ZIP archives, SHA-256 verified |
| **Bronze** | Raw data as received, with ingestion timestamp and source file |
| **Silver** | 52 typed columns, unique `flight_id`, pseudonymised tail number, 16 validation rules, quarantine |
| **Gold** | Analytical cube + 4 views (airline, airport, route, period), ML features, predictions |

## 5. Machine Learning

- **Target:** `arr_del15` – 1 if the flight arrives ≥ 15 minutes late.
- **Features:** 15 variables known before departure (airline, airports, time block, day, month, distance, scheduled duration…) + 2 derived hours. Post-departure columns are excluded and checked by a unit test.
- **Models:** Logistic Regression and Gradient-Boosted Trees (Spark MLlib), compared in MLflow.
- **Temporal validation:** training on **2022–2024**, test on **2025** (2020–2021 excluded: COVID period).
- **Result:** GBT registered in MLflow as `flightdelay-arr-delay` v1 (Production) – F1 0.406, AUC 0.647.
- The model favours recall (≈ 42 % of flights flagged vs ≈ 19 % actually late): it is a **risk indicator**, not a certainty.

## 6. Technology Stack

| Area | Tools (versions) |
|---|---|
| Processing | Apache Spark 3.5.8 (PySpark, Spark SQL, Structured Streaming, MLlib) |
| Storage | Delta Lake 3.3.2 · MinIO (S3) · PostgreSQL 16.6 |
| Streaming | Apache Kafka 3.7.0 (KRaft) · Kafka UI · *Kafka Connect (planned)* |
| Data quality | Great Expectations 1.25.0 |
| Orchestration & ML tracking | Apache Airflow 2.10.5 · MLflow 2.19.0 |
| Visualisation | Apache Superset 6.1.0 · Grafana 12.0.0 · Streamlit 1.68.0 (portal) |
| Infrastructure | Docker Compose (single shared environment) |

## 7. Quick Start

**Prerequisites:** Docker Desktop (≥ 8 GB RAM for Docker, ≥ 15 GB free disk), Git, PowerShell or a shell.

```powershell
# 1. Configuration (never commit .env)
Copy-Item .env.example .env      # then change every password in .env

# 2. Build the shared Spark image, then start the services
docker compose build spark-batch
docker compose --profile batch --profile portal up -d
docker compose ps
```

Services are grouped into **profiles** (MinIO and PostgreSQL always start):

| Profile | Services | Interfaces |
|---|---|---|
| *(always)* | `minio`, `postgres` | MinIO console http://localhost:9001 · PostgreSQL `localhost:5433` |
| `batch` | `spark-batch`, `superset` | Spark UI http://localhost:4040 · Superset http://localhost:8088 |
| `streaming` | `kafka`, `kafka-ui`, `spark-streaming`, `grafana` | Kafka UI http://localhost:8080 · Grafana http://localhost:3000 |
| `ml` | `spark-batch`, `mlflow`, `airflow` | MLflow http://localhost:5000 · Airflow http://localhost:8090 |
| `portal` | `portal` | Portal http://localhost:8501 |

> ⚠️ Never run `docker compose down -v`: `-v` deletes the volumes (Data Lake, PostgreSQL).
> Full guide: [`docs/architecture/docker_compose_unifie.md`](docs/architecture/docker_compose_unifie.md).

## 8. Running the Pipelines

```powershell
# Batch: stage -> bronze -> silver -> quality -> gold -> export (use --dry-run to preview)
docker compose exec spark-batch python -m src.batch.run_batch --years 2025 --dry-run

# Machine learning: features -> train -> register -> predict
docker compose exec spark-batch python -m src.ml.run_ml --dry-run

# Tests (unit tests + 14 integration tests on the full Data Lake)
docker compose exec spark-batch python -m pytest tests/unit -q
docker compose exec spark-batch python -m pytest -m integration -q
```

Airflow orchestrates the whole chain with the DAG `flightdelay_pipeline`
(download → landing → batch → tests → features → train/register → predict → check_stream).

## 9. Dashboards and Portal

- **Superset – « Performance des vols »**: KPIs, monthly trend, airlines, airports, routes, day × hour heatmap, delay causes.
- **Superset – « Prédiction des retards »**: model predictions.
- **Grafana**: real-time monitoring of the stream (aircraft positions).
- **Streamlit portal** (read-only on PostgreSQL), in two spaces:
  - *Decision-maker space*: key figures, historical analysis with filters, prediction search, real-time departure board;
  - *Behind the scenes*: architecture, data pipeline, data quality, governance, service supervision, team.

## 10. Repository Structure

```text
Projet_BigData/
├── dashboards/superset/        # Superset dashboard exports
├── docs/
│   ├── architecture/           # Unified Docker Compose guide, stack versions, architecture diagram
│   ├── data/                   # Data catalogue, Silver schema, BTS inventory
│   ├── handover/               # Hand-over notes between members, real-time prediction contract
│   └── quality/                # Great Expectations reports
├── infra/                      # Former streaming environment (kept until validation)
├── infrastructure/docker/      # Spark image (batch-dev), ML image (ml-dev), PostgreSQL init scripts
├── notebooks/                  # BTS exploration
├── orchestration/dags/         # Airflow DAG
├── reports/ml/                 # Registered model report
├── scripts/                    # Download, MinIO buckets, checks
├── src/
│   ├── batch/                  # Ingestion, Bronze, Silver, Gold, export, run_batch
│   ├── common/                 # Spark session, config, Silver schema, cleaning
│   ├── ml/                     # Target, features, training, evaluation, registry, prediction
│   ├── portal/                 # Streamlit portal
│   ├── quality/                # Great Expectations suites
│   └── streaming/              # Kafka producers, Structured Streaming, real-time scoring
├── tests/                      # Unit and integration tests
├── docker-compose.yml          # Unified environment (profiles)
└── .env.example                # Configuration template (no secrets)
```

Large datasets are **never** stored in Git: they live in MinIO (Docker volumes).

## 11. Documentation

| Document | Content |
|---|---|
| [`docs/data/catalog.md`](docs/data/catalog.md) | Data catalogue, lineage, Gold dictionary |
| [`docs/data/silver_schema.md`](docs/data/silver_schema.md) | Silver schema and validation rules |
| [`docs/quality/gx_silver_report.md`](docs/quality/gx_silver_report.md) | Data-quality results 2020–2025 |
| [`docs/handover/transmission_M1_silver.md`](docs/handover/transmission_M1_silver.md) | Batch hand-over (M1) |
| [`docs/handover/transmission_M3_ml.md`](docs/handover/transmission_M3_ml.md) | ML hand-over and model contract (M3) |
| [`docs/handover/contrat_predictions_temps_reel.md`](docs/handover/contrat_predictions_temps_reel.md) | Real-time prediction contract |
| [`docs/architecture/docker_compose_unifie.md`](docs/architecture/docker_compose_unifie.md) | Unified environment guide |

## 12. Governance and Security

- No personal passenger data (BTS contains operational flight data only).
- Traceability: SHA-256 of every source file, origin columns in Bronze, Delta history, lineage in the catalogue.
- Minimisation: Silver keeps 52 useful columns out of 109.
- Pseudonymisation: aircraft tail number replaced by a salted SHA-256 hash (`PSEUDO_KEY`).
- Secrets only in environment variables (`.env`, never committed); the portal connects read-only.

## 13. Project Status

| Component | Status |
|---|---|
| Batch pipeline (Landing → Bronze → Silver → Gold → PostgreSQL) | ✅ Done – 6 years processed and tested |
| Data quality (Great Expectations) | ✅ Done |
| Superset « Performance des vols » | ✅ Done |
| ML model (GBT, MLflow) and 2025 predictions | ✅ Done |
| Airflow orchestration | ✅ Done |
| Unified Docker Compose | ✅ Batch profile validated · streaming and ML profiles under validation |
| Streaming (OpenSky, METAR, Structured Streaming, Grafana) | 🚧 Working in the member's environment, being adapted to the unified environment |
| Real-time scoring of the BTS replay | 🚧 In progress (test producer, real 2025 replay to plug in) |
| Batch / streaming reconciliation (Delta MERGE) | 🚧 Planned |
| Streamlit portal | ✅ Done (real-time page in demo mode until the replay is live) |

## 14. Team

| Member | Responsibility |
|---|---|
| **Samia Jrida** | Data Engineering & Batch Processing |
| **Hajar Nabaoui** | Streaming & Infrastructure |
| **Wissal Halimi** | Machine Learning & Orchestration |
