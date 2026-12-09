# Superset 6.1.0 (derniere version publiee) + pilote PostgreSQL.
# Depuis la 4.1, l'image officielle standard est "minimale" : elle n'inclut pas de pilote de base de donnees.
# Methode recommandee par la documentation Superset : ajouter le pilote dans l'environnement virtuel de l'image.
FROM apache/superset:6.1.0

USER root
RUN . /app/.venv/bin/activate && uv pip install "psycopg2-binary>=2.9,<3"
USER superset
