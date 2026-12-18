# Image Airflow du Membre 3 (Wissal) : orchestrateur du pipeline.
# Apache Airflow 2.10 + client Docker (pour 'docker exec' dans spark-batch).
FROM apache/airflow:2.10.5-python3.11

USER root
# Client Docker uniquement (docker.io fournit le CLI ; le demon n'est pas utilise,
# on se contente du socket /var/run/docker.sock monte dans le compose).
RUN apt-get update \
 && apt-get install -y --no-install-recommends docker.io \
 && rm -rf /var/lib/apt/lists/*
USER airflow
