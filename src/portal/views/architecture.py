"""COULISSES - Architecture Lambda + Medallion, composant par composant."""
from __future__ import annotations

import html

import streamlit as st

from src.portal.style import card, page_header, plane_svg, space

page_header("Architecture", "Architecture Lambda (batch + streaming) et lakehouse Medallion", rotate=135)

# couleur par couche du schema
LAYERS = [
    ("Sources", "#6B7F99", ["BTS (2020–2025)", "OpenSky Network", "METAR"]),
    ("Ingestion", "#F28C28", ["MinIO · landing", "Kafka (KRaft)"]),
    ("Traitement", "#0A6FD6", ["Spark batch", "Spark Structured Streaming", "Great Expectations", "Spark MLlib"]),
    ("Stockage", "#12A37A", ["Delta Lake : Bronze · Silver · Gold", "PostgreSQL (tables Gold)"]),
    ("Restitution", "#7A5AF8", ["Superset", "Grafana", "Portail"]),
]
ORCH = ["Airflow (orchestration)", "MLflow (suivi des modèles)", "Docker Compose (environnement commun)"]

cols_html = ""
for i, (name, color, items) in enumerate(LAYERS):
    boxes = "".join(f'<div style="background:#fff;border:1px solid #E1ECF8;border-left:4px solid {color};'
                    f'border-radius:10px;padding:.45rem .6rem;margin-top:.45rem;font-size:.86rem;color:#0F2A47">'
                    f'{html.escape(x)}</div>' for x in items)
    arrow = (f'<div style="display:flex;align-items:center;padding:0 .15rem">{plane_svg(18, "#9CC6EE", 90)}</div>'
             if i < len(LAYERS) - 1 else "")
    cols_html += (f'<div style="flex:1;min-width:140px"><div style="font-weight:700;color:{color};'
                  f'font-size:.8rem;text-transform:uppercase;letter-spacing:.06em">{name}</div>{boxes}</div>{arrow}')
orch_html = " · ".join(html.escape(x) for x in ORCH)
st.markdown(
    f'<div class="fd-card"><div style="display:flex;gap:.3rem;flex-wrap:wrap">{cols_html}</div>'
    f'<div style="margin-top:1rem;padding:.55rem .8rem;border-radius:10px;background:#F3F8FE;'
    f'border:1px dashed #B9D6F3;font-size:.86rem;color:#0F2A47">Transverse : {orch_html}</div></div>',
    unsafe_allow_html=True)

space()
st.subheader("Les deux chemins de l'architecture Lambda")
a, b = st.columns(2)
with a:
    card("Chemin batch (historique)", items=[
        "Téléchargement des 72 fichiers BTS mensuels, dépôt dans MinIO (landing)",
        "Spark : Bronze (brut) → Silver (nettoyé, contrôlé) → Gold (cube analytique)",
        "Export des tables Gold vers PostgreSQL, dashboards Superset",
        "Entraînement du modèle sur 2022–2024, test sur 2025"], badge="Batch", badge_kind="batch")
with b:
    card("Chemin streaming (temps réel)", items=[
        "Producteurs OpenSky et METAR, rejeu des vols BTS → Kafka",
        "Spark Structured Streaming : Bronze → Silver → Gold du flux",
        "Scoring en continu des vols rejoués par le modèle MLflow en Production",
        "Export vers PostgreSQL, monitoring Grafana et page Temps réel du portail",
        "Réconciliation batch / streaming dans Gold (MERGE Delta)"], badge="Streaming", badge_kind="stream")

# ---------------- fiche par composant ----------------
COMPONENTS = {
    "MinIO": ("Stockage objet compatible S3 : buckets flightdelay-landing (fichiers bruts) et flightdelay-lake "
              "(tables Delta).", "chainguard/minio", "Commun", "http://localhost:9001"),
    "Delta Lake": ("Format des tables Bronze, Silver et Gold : transactions ACID, historique des versions, "
                   "réécriture idempotente.", "3.3.2", "Commun", None),
    "Spark": ("Moteur de traitement : batch, Structured Streaming, Spark SQL (cube) et MLlib (modèles).",
              "3.5.8 (PySpark)", "Commun", "http://localhost:4040"),
    "Great Expectations": ("Contrôles qualité de la table Silver : 49 attentes critiques, 8 de surveillance.",
                           "1.25.0", "Samia (M1)", None),
    "Kafka": ("Bus de messages du temps réel (mode KRaft) : topics aircraft-states (OpenSky), weather-metar (météo) et flight-events (rejeu des vols BTS).",
              "3.7.0", "Hajar (M2)", "http://localhost:8080"),
    "PostgreSQL": ("Base de restitution : tables Gold du batch, du flux et des prédictions.",
                   "16.6", "Commun", None),
    "Superset": ("Dashboards analytiques et prédictifs pour les décideurs.", "6.1.0", "Samia (M1) · Wissal (M3)",
                 "http://localhost:8088"),
    "Grafana": ("Monitoring du flux temps réel.", "12.0.0", "Hajar (M2)", "http://localhost:3000"),
    "Airflow": ("Orchestration : chaîne batch, entraînement, prédiction et vérification du flux.", "2.10.5",
                "Wissal (M3)", "http://localhost:8090"),
    "MLflow": ("Suivi des expériences et registre des modèles.", "2.19.0", "Wissal (M3)", "http://localhost:5000"),
    "Docker Compose": ("Environnement commun : un seul MinIO, un seul PostgreSQL, profils batch / streaming / ml / "
                       "portal.", "Compose unifié", "Commun", None),
}
space()
st.subheader("Détail d'un composant")
name = st.pills("Composant", list(COMPONENTS), default="Spark", label_visibility="collapsed")
if name:
    role, version, owner, url = COMPONENTS[name]
    left, right = st.columns([3, 1])
    with left:
        card(name, role, f"Version : {version}", "info")
    with right:
        card("Responsable", owner)
        if url:
            st.link_button("Ouvrir l'interface", url, icon=":material/open_in_new:", width="stretch")
