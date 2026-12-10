"""Machine Learning et orchestration (Membre 3 - Wissal).

Pipeline : silver/bts_flights -> gold/ml_features -> entrainement Spark MLlib
(logistique + GBT) -> MLflow -> gold/predictions -> PostgreSQL -> Superset.
Orchestration : src/ml/run_ml.py et orchestration/dags/.
"""
