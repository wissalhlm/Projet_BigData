"""Portail de presentation FlightDelay Analytics (Streamlit).

Deux espaces :
  - Espace decideur     : ce que voit le client (compagnies, aeroports)
  - Coulisses du projet : comment la plateforme est construite (equipe, jury)

Lancement : docker compose --profile portal up -d portal   ->  http://localhost:8501
"""
from __future__ import annotations

from pathlib import Path

import streamlit as st

from src.portal.style import inject_css

HERE = Path(__file__).resolve().parent
VIEWS = HERE / "views"

st.set_page_config(page_title="FlightDelay Analytics", page_icon="✈️", layout="wide")
inject_css()

pages = {
    "Espace décideur": [
        st.Page(VIEWS / "accueil.py", title="Accueil", icon=":material/home:", default=True),
        st.Page(VIEWS / "analyse.py", title="Analyse historique", icon=":material/insights:"),
        st.Page(VIEWS / "prediction.py", title="Prédiction", icon=":material/online_prediction:"),
        st.Page(VIEWS / "temps_reel.py", title="Temps réel", icon=":material/flight:"),
    ],
    "Coulisses du projet": [
        st.Page(VIEWS / "architecture.py", title="Architecture", icon=":material/account_tree:"),
        st.Page(VIEWS / "pipeline.py", title="Pipeline de données", icon=":material/conversion_path:"),
        st.Page(VIEWS / "qualite.py", title="Qualité des données", icon=":material/verified:"),
        st.Page(VIEWS / "gouvernance.py", title="Gouvernance & sécurité", icon=":material/shield:"),
        st.Page(VIEWS / "supervision.py", title="Supervision", icon=":material/monitor_heart:"),
        st.Page(VIEWS / "equipe.py", title="Équipe", icon=":material/groups:"),
    ],
}

st.logo(str(HERE / "assets" / "logo.svg"), size="large", icon_image=str(HERE / "assets" / "icon.svg"))

st.navigation(pages).run()

with st.sidebar:
    st.caption("Projet Big Data · Samia Jrida · Hajar Nabaoui · Wissal Halimi")
