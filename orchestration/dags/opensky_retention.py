"""DAG opensky_retention : conservation des donnees OpenSky (fiche, section 5).   [M2 - Hajar]

Chaque nuit : suppression des positions de plus de 30 jours et des avions non commerciaux
(Bronze, Silver, Gold et PostgreSQL), puis VACUUM Delta. Voir src/streaming/retention_opensky.py.
"""
from __future__ import annotations

import datetime as dt
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = os.getenv("SPARK_CONTAINER", "spark-batch")
EXEC = f"docker exec -w /workspace {SPARK}"

with DAG(
    dag_id="opensky_retention",
    description="FlightDelay Analytics : conservation OpenSky (30 jours, vols commerciaux uniquement)",
    schedule="0 3 * * *",           # chaque nuit a 3 h
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    default_args={"owner": "hajar", "retries": 1, "retry_delay": dt.timedelta(minutes=10)},
    tags=["flightdelay", "streaming", "gouvernance", "m2"],
) as dag:
    BashOperator(
        task_id="purge_opensky",
        bash_command=f"{EXEC} python -m src.streaming.retention_opensky --days 30",
    )
