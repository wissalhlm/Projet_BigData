"""COULISSES - Supervision : etat de chaque service du Docker Compose et liens vers les interfaces."""
from __future__ import annotations

import socket

import streamlit as st

from src.portal.style import card, page_header, space

page_header("Supervision", "État des services de la plateforme (vérification toutes les 15 secondes)", rotate=100)

# (service, hote:port dans le reseau Docker, profil, interface web cote navigateur)
SERVICES = [
    ("MinIO", "minio", 9000, "socle", "http://localhost:9001"),
    ("PostgreSQL", "postgres", 5432, "socle", None),
    ("Superset", "superset", 8088, "batch", "http://localhost:8088"),
    ("Kafka", "kafka", 9092, "streaming", None),
    ("Kafka UI", "kafka-ui", 8080, "streaming", "http://localhost:8080"),
    ("Grafana", "grafana", 3000, "streaming", "http://localhost:3000"),
    ("MLflow", "mlflow", 5000, "ml", "http://localhost:5000"),
    ("Airflow", "airflow", 8080, "ml", "http://localhost:8090"),
]


def is_up(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except OSError:
        return False


@st.fragment(run_every="15s")
def board() -> None:
    cols = st.columns(4)
    up = 0
    for i, (name, host, port, profile, url) in enumerate(SERVICES):
        ok = is_up(host, port)
        up += ok
        link = (f'<a href="{url}" target="_blank" class="{"" if ok else "off"}">Ouvrir ↗</a>' if url else "")
        with cols[i % 4]:
            st.markdown(
                f'<div class="fd-card" style="margin-bottom:.9rem"><div class="fd-svc" style="margin:0">'
                f'<h4 style="margin:0"><span class="fd-dot {"on" if ok else "off"}"></span>{name}</h4>{link}</div>'
                f'<p style="margin-top:.45rem">{"En service" if ok else "Arrêté"} · profil <b>{profile}</b></p></div>',
                unsafe_allow_html=True)
    st.caption(f"{up}/{len(SERVICES)} services en service. Un service « arrêté » appartient souvent à un profil "
               "non démarré (docker compose --profile <profil> up -d).")


board()
space()
a, b = st.columns(2)
with a:
    card("Démarrer la plateforme", items=[
        "docker compose up -d  (profils de COMPOSE_PROFILES dans .env)",
        "docker compose --profile batch --profile streaming --profile ml --profile portal up -d",
        "docker compose ps"], badge="PowerShell, racine du dépôt", badge_kind="info")
with b:
    card("Règles de sécurité", items=[
        "Ne jamais lancer docker compose down -v (supprime le Data Lake)",
        "Ne jamais committer le fichier .env"], badge="Important", badge_kind="todo")
