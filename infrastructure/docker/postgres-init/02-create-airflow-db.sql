-- Execute automatiquement au PREMIER demarrage de PostgreSQL (volume vide).
-- Base "airflow" : metadonnees d'Airflow (DAG, executions des taches).
-- Volume deja existant : creer la base a la main (docs/architecture/docker_compose_unifie.md).
CREATE DATABASE airflow;
