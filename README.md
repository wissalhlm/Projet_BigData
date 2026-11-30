# ✈️ FlightDelay Analytics

### Big Data Platform for Flight Delay Analysis and Prediction

## 1. Project Overview

FlightDelay Analytics is a Big Data decision-support platform designed to analyze historical flight delays and predict the risk of arrival delays.

The platform combines historical flight data with real-time aviation data to help airlines and airport managers anticipate disruptions and improve operational decision-making.

## 2. Business Problem

Flight delays are caused by several factors, including weather conditions, airport congestion, airline operations, and other operational disruptions.

This project aims to:
- Analyze historical flight performance.
- Identify factors associated with flight delays.
- Predict arrival delays of 15 minutes or more.
- Monitor current air traffic and weather conditions.
- Provide analytical dashboards and real-time monitoring.

## 3. Data Sources

| Source | Data | Usage |
|---|---|---|
| BTS | Historical flight records (2020–2025) | Batch processing and ML |
| OpenSky Network | Aircraft positions and states | Real-time traffic monitoring |
| Aviation Weather Center (METAR) | Airport weather observations | Real-time weather monitoring |

Historical BTS flights will also be replayed through Kafka to simulate a real-time event stream.

## 4. Architecture

The project follows a Lambda Architecture organized using the Medallion approach:

- **Batch Layer:** Historical BTS data processing with Apache Spark.
- **Speed Layer:** Real-time event processing using Kafka and Spark Structured Streaming.
- **Serving Layer:** Analytical and predictive results stored in Delta Lake and PostgreSQL.

### Medallion Layers

- **Bronze:** Raw ingested data.
- **Silver:** Cleaned, validated and standardized data.
- **Gold:** Analytical tables, ML features and predictions.

## 5. Machine Learning Objective

The main prediction objective is to classify whether a flight will experience an arrival delay of at least 15 minutes.

Target variable:

`is_delayed_15`

Models:
- Logistic Regression
- Gradient-Boosted Trees (GBT)

Evaluation metrics:
- AUC
- Precision
- Recall
- F1-score

Temporal validation: Training on 2022–2024 and testing on 2025.

## 6. Technology Stack

- **Programming:** Python, SQL
- **Big Data:** Apache Spark, Spark SQL, Spark MLlib
- **Streaming:** Apache Kafka, Kafka Connect
- **Storage:** MinIO, Delta Lake, PostgreSQL
- **Data Quality:** Great Expectations
- **Orchestration:** Apache Airflow
- **Experiment Tracking:** MLflow
- **Visualization:** Apache Superset, Grafana
- **Infrastructure:** Docker Compose

## 7. Team Organization

| Member | Responsibility |
|---|---|
| Samia Jrida | Data Engineering and Batch Processing |
| Hajar Nabaoui | Streaming and Infrastructure |
| Wissal Halimi | Machine Learning and Orchestration |

## 8. Repository Structure

```text
Projet_BigData/
├── config/
├── data/
├── dashboards/
├── docs/
├── infrastructure/
├── notebooks/
├── orchestration/
├── reports/
├── sql/
├── src/
│   ├── batch/
│   ├── common/
│   ├── ml/
│   ├── monitoring/
│   ├── quality/
│   └── streaming/
└── tests/
```

## 9. Project Status

🚧 Project under development.

## 10. Team

Developed by:
- Samia Jrida
- Wissal Halimi
- Hajar Nabaoui

Academic Big Data Decision-Making Project – 2026.