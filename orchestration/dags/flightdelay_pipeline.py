"""DAG Airflow « flightdelay_pipeline » — orchestration M3 (Wissal).

Fiche : « Airflow lance la chaîne batch et l'entraînement, et vérifie que
le flux tourne ».

Chaque tache fait un `docker exec` dans le conteneur spark-batch (le code
est monte dans /workspace) : pas de dependance Python entre Airflow et Spark,
le DAG reste lisible et chaque etape a son code retour.

Chainage :
  download_bts -> upload_landing -> run_batch -> integration_tests
  -> ml_features -> ml_train_register -> ml_predict -> reconcile_stream -> check_stream

Periode : par defaut le mois il y a ~2 mois (delai de publication BTS),
dans l'annee/le mois du data_interval. Surcharge possible au declenchement :
  {"year": 2025, "month": 1, "sample_fraction": 0.05, "stream_table": "s3a://..."}

PRE-REQUIS INITIAL (une seule fois, avant le premier run complet) :
  - environnement demarre : dml up -d --build  (voir ml-dev/README.md)
  - donnees historique : les annees 2022-2025 doivent deja exister dans
    gold/ml_features, sinon lancer manuellement :
      dml exec spark-batch python -m src.ml.run_ml --steps features
"""
from __future__ import annotations

import datetime as dt
import os

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

SPARK = os.getenv("SPARK_CONTAINER", "spark-batch")
EXEC = f"docker exec -w /workspace {SPARK}"

# periode cible : params ou data_interval - 2 mois (BTS publie avec ~6 semaines de retard)
Y = "{{ params.year or (data_interval_end or logical_date).subtract(months=2).year }}"
M = "{{ params.month or (data_interval_end or logical_date).subtract(months=2).month }}"

DEFAULT_ARGS = {
    "owner": "wissal",
    "retries": 1,
    "retry_delay": dt.timedelta(minutes=5),
}

with DAG(
    dag_id="flightdelay_pipeline",
    description="FlightDelay Analytics : batch BTS -> Gold -> ML (LR/GBT, MLflow) -> predictions -> verification du flux",
    schedule="0 6 15 * *",          # le 15 de chaque mois (apres publication BTS)
    start_date=dt.datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        # year/month sans 'type' : la valeur par defaut est dynamique
        # (data_interval - 2 mois), None doit rester un defaut valide.
        "year": Param(None, description="annee cible (defaut : il y a 2 mois)"),
        "month": Param(None, description="mois cible (defaut : il y a 2 mois)"),
        "sample_fraction": Param(0.05, type="number",
                                 description="fraction du train pour l'entrainement ML"),
        "stream_table": Param("s3a://flightdelay-lake/gold/flights_live",
                              type="string",
                              description="table Delta Gold du flux (a aligner avec M2)"),
        "stream_max_age": Param(120, type="integer",
                                description="age max accepte du flux (minutes)"),
    },
    tags=["flightdelay", "batch", "ml", "m3"],
) as dag:

    t_download = BashOperator(
        task_id="download_bts",
        owner="samia",          # partie batch (Membre 1)
        bash_command=f"{EXEC} python scripts/bts/download_bts.py --years {Y} --months {M}",
    )

    t_upload = BashOperator(
        task_id="upload_landing",
        owner="samia",          # partie batch (Membre 1)
        bash_command=(f"{EXEC} python -m src.batch.ingestion.upload_bts_landing "
                      f"--years {Y} --months {M}"),
    )

    t_batch = BashOperator(
        task_id="run_batch",
        owner="samia",          # partie batch (Membre 1)
        bash_command=f"{EXEC} python -m src.batch.run_batch --years {Y} --months {M}",
    )

    t_tests = BashOperator(
        task_id="integration_tests",
        owner="samia",          # partie batch (Membre 1)
        bash_command=f"{EXEC} python -m pytest -m integration -q",
    )

    t_features = BashOperator(
        task_id="ml_features",
        bash_command=f"{EXEC} python -m src.ml.run_ml --steps features --years {Y}",
    )

    t_train_register = BashOperator(
        task_id="ml_train_register",
        bash_command=(f"{EXEC} python -m src.ml.run_ml --steps train register "
                      f"--sample-fraction {{{{ params.sample_fraction }}}}"),
    )

    t_predict = BashOperator(
        task_id="ml_predict",
        bash_command=f"{EXEC} python -m src.ml.run_ml --steps predict --predict-year {Y}",
    )

    t_reconcile = BashOperator(
        task_id="reconcile_stream",
        bash_command=f"{EXEC} python -m src.streaming.reconcile_flights",
    )

    t_check_stream = BashOperator(
        task_id="check_stream",
        bash_command=(f"{EXEC} python scripts/checks/check_stream.py "
                      f"--table {{{{ params.stream_table }}}} "
                      f"--max-age-minutes {{{{ params.stream_max_age }}}}"),
        retries=2,
    )

    (t_download >> t_upload >> t_batch >> t_tests
     >> t_features >> t_train_register >> t_predict >> t_reconcile >> t_check_stream)