"""ESPACE DECIDEUR - Accueil : le probleme, l'objectif et les chiffres cles (tables Gold)."""
from __future__ import annotations

import json
from pathlib import Path

import streamlit as st

from src.portal.db import query
from src.portal.style import card, fr_int, fr_num, fr_pct, hero, kpi, space

REPO = Path(__file__).resolve().parents[3]
MODEL_REPORT = REPO / "reports" / "ml" / "registered_model.json"

KPI_SQL = """
SELECT SUM(flights)                                                            AS flights,
       SUM(delayed15_flights)::float / NULLIF(SUM(flights_with_arr_status), 0) AS delay_rate,
       SUM(cancelled_flights)::float / NULLIF(SUM(flights), 0)                AS cancellation_rate,
       SUM(sum_arr_delay_min)::float / NULLIF(SUM(n_arr_delay), 0)            AS avg_arr_delay,
       MIN(year) AS first_year, MAX(year) AS last_year,
       COUNT(DISTINCT carrier_code) AS carriers
FROM gold_performance_company
"""
AIRPORTS_SQL = "SELECT COUNT(DISTINCT airport) AS airports FROM gold_performance_airport"

hero("FlightDelay Analytics",
     "Plateforme Big Data d'analyse et de prédiction des retards aériens à l'arrivée (≥ 15 min), "
     "pour les compagnies aériennes et les gestionnaires d'aéroports.",
     ["Architecture Lambda", "Medallion Bronze · Silver · Gold", "Spark 3.5.8 · Delta Lake 3.3.2"])

try:
    k = query(KPI_SQL).iloc[0]
    airports = query(AIRPORTS_SQL).iloc[0]["airports"]
except Exception as exc:  # base indisponible : message clair, aucun chiffre invente
    st.error(f"Impossible de lire les tables Gold dans PostgreSQL : {exc}")
    st.stop()

st.subheader("Chiffres clés")
c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi("Vols analysés", fr_int(k["flights"]), f"{int(k['first_year'])} – {int(k['last_year'])}")
with c2:
    kpi("Taux de retard", fr_pct(k["delay_rate"]), "arrivée ≥ 15 min")
with c3:
    kpi("Retard moyen", f"{fr_num(k['avg_arr_delay'])} min", "à l'arrivée")
with c4:
    kpi("Taux d'annulation", fr_pct(k["cancellation_rate"], 2), "vols programmés")
space()
c5, c6, c7, c8 = st.columns(4)
with c5:
    kpi("Compagnies", fr_int(k["carriers"]), "compagnies aériennes")
with c6:
    kpi("Aéroports", fr_int(airports), "au départ ou à l'arrivée")
with c7:
    kpi("Années de données", str(int(k["last_year"]) - int(k["first_year"]) + 1), "BTS On-Time Performance")
with c8:
    if MODEL_REPORT.exists():
        m = json.loads(MODEL_REPORT.read_text(encoding="utf-8"))
        kpi(f"Modèle ({m['metric'].upper()})", fr_num(m["metric_value"], 3),
            f"{m['model_name']} v{m['version']} · {m['stage']}")
    else:
        kpi("Modèle", "–", "rapport ML absent")

space()
st.subheader("Le projet")
left, right = st.columns(2)
with left:
    card("Le problème",
         "Les retards aériens dépendent de la météo, de la congestion des aéroports et des opérations "
         "des compagnies. Ils perturbent les plannings et coûtent cher aux compagnies comme aux passagers.")
with right:
    card("L'objectif",
         "Aider les compagnies et les aéroports à anticiper : analyser l'historique des vols, identifier "
         "les facteurs de retard, prédire le risque de retard ≥ 15 min et suivre le trafic en temps réel.")

space()
st.subheader("Sources de données")
s1, s2, s3 = st.columns(3)
with s1:
    card("BTS · On-Time Performance", "Historique des vols intérieurs américains, 2020 à 2025.",
         "Batch", "batch")
with s2:
    card("OpenSky Network", "Positions, altitude et vitesse des avions en direct.", "Streaming", "stream")
with s3:
    card("Aviation Weather Center (METAR)", "Observations météo des aéroports en direct.",
         "Streaming", "stream")

space()
st.subheader("Que trouver dans ce portail ?")
a, b = st.columns(2)
with a:
    card("Espace décideur", items=[
        "Analyse historique : retards par période, compagnie, aéroport et cause",
        "Prédiction : risque de retard des vols",
        "Temps réel : départs avec prédiction, trafic aérien et météo"], badge="Pour les compagnies et aéroports")
with b:
    card("Coulisses du projet", items=[
        "Architecture, pipeline de données et qualité",
        "Gouvernance et sécurité (RGPD)",
        "Supervision des services et équipe"], badge="Pour l'équipe et le jury")

st.caption("Chiffres lus en direct dans les tables Gold de PostgreSQL (lecture seule).")
