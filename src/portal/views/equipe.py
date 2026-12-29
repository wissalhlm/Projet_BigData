"""COULISSES - Equipe : roles et livrables (fiche, section 6)."""
from __future__ import annotations

import streamlit as st

from src.portal.style import card, page_header, space

page_header("Équipe", "Trois axes de charge équivalente, intégrés par des tâches communes", rotate=200)

MEMBERS = [
    ("Samia Jrida", "Data Engineering & Batch", [
        "Téléchargement et exploration des données BTS", "Stockage des fichiers dans MinIO",
        "Pipeline Spark batch : Bronze et Silver", "Great Expectations",
        "Cube analytique avec Spark SQL", "Dashboard Superset « Performance des vols »",
        "Documentation des données et catalogue",
        "Intégration des branches et portail Streamlit"], "batch"),
    ("Hajar Nabaoui", "Streaming & Infrastructure", [
        "Docker Compose et environnement commun", "Configuration Kafka et topics",
        "Producteurs OpenSky, METAR et rejeu BTS", "Spark Structured Streaming : Bronze / Silver du flux",
        "Réconciliation batch / streaming dans Gold", "Scoring temps réel du flux et consumer METAR",
        "Dashboard Grafana et monitoring"], "stream"),
    ("Wissal Halimi", "Machine Learning & Orchestration", [
        "Cible et features (avec Membre 1)", "Entraînement et comparaison des modèles Spark MLlib",
        "Évaluation et suivi des expériences avec MLflow", "DAG Airflow : batch et entraînement",
        "Dashboard Superset « Prédiction des retards »", "Intégration du modèle dans le flux (avec Membre 2)"],
     "info"),
]
cols = st.columns(3)
for col, (name, role, items, kind) in zip(cols, MEMBERS):
    with col:
        card(name, items=items, badge=role, badge_kind=kind)

space()
st.subheader("Tâches communes")
common = ["Définition du schéma des données", "Nettoyage partagé PySpark", "Définition des features",
          "Intégration du modèle dans le streaming", "Tests de bout en bout", "Rapport et présentation",
          "Préparation de la démonstration"]
a, b = st.columns(2)
with a:
    card("Travail d'intégration", items=common[:4])
with b:
    card("Livraison", items=common[4:])

space()
st.subheader("Stack technique")
st.markdown(" ".join(f'<span class="fd-badge info" style="margin:.2rem .3rem .2rem 0">{t}</span>' for t in [
    "Python", "Kafka", "Spark 3.5.8", "Structured Streaming", "Spark SQL", "Spark MLlib", "Delta Lake 3.3.2",
    "MinIO", "Great Expectations 1.25.0", "PostgreSQL 16.6", "Airflow 2.10.5", "MLflow 2.19.0",
    "Superset 6.1.0", "Grafana 12.0.0", "Streamlit 1.68.0", "Docker Compose"]), unsafe_allow_html=True)
