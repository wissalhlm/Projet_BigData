# Portail de presentation du projet (Streamlit), lecture seule sur PostgreSQL.
FROM python:3.11-slim-bookworm

COPY requirements-portal.txt /tmp/requirements-portal.txt
RUN pip install --no-cache-dir -r /tmp/requirements-portal.txt

# Theme du portail (couleurs aviation : bleu nuit, cyan, orange)
COPY .streamlit/config.toml /root/.streamlit/config.toml

# Le depot est monte dans /workspace (lecture seule) par le compose
WORKDIR /workspace
ENV PYTHONPATH=/workspace
EXPOSE 8501
CMD ["streamlit", "run", "src/portal/app.py", "--server.port=8501", "--server.address=0.0.0.0"]
