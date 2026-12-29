"""COULISSES - Pipeline de donnees batch : Sources -> Landing -> Bronze -> Silver -> Gold -> PostgreSQL."""
from __future__ import annotations

import csv
import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from src.portal.db import query
from src.portal.style import SKY, card, fr_int, fr_num, page_header, plane_svg, space, style_chart

REPO = Path(__file__).resolve().parents[3]
INVENTORY = REPO / "docs" / "data" / "inventory" / "bts_files_inventory.csv"
GX_RESULTS = REPO / "docs" / "quality" / "gx_silver_results.json"
GOLD_TABLES = ["gold_flight_performance_cube", "gold_performance_company", "gold_performance_airport",
               "gold_performance_route", "gold_performance_period"]

page_header("Pipeline de données", "Du fichier BTS brut au dashboard : chaque étape et ses volumes")

if not INVENTORY.exists() or not GX_RESULTS.exists():
    st.error("Inventaire BTS ou rapport qualité introuvable dans le dépôt.")
    st.stop()

with INVENTORY.open(encoding="utf-8") as f:
    inv = list(csv.DictReader(f))
gx = json.loads(GX_RESULTS.read_text(encoding="utf-8"))
n_files = len(inv)
zip_go = sum(int(r["zip_bytes"]) for r in inv) / 1e9
csv_go = sum(int(r["csv_bytes"]) for r in inv) / 1e9
src_rows = sum(int(r["n_rows"]) for r in inv)
bronze = sum(y["bronze_rows"] for y in gx)
quarantine = sum(y["quarantine_rows"] for y in gx)
silver = bronze - quarantine
try:
    gold_rows = {t: int(query(f"SELECT COUNT(*) AS n FROM {t}").iloc[0]["n"]) for t in GOLD_TABLES}
except Exception as exc:
    st.error(f"Impossible de lire PostgreSQL : {exc}")
    st.stop()

STEPS = [
    ("Sources BTS", "#6B7F99", f"{n_files} fichiers", f"ZIP mensuels {gx[0]['year']}–{gx[-1]['year']}, "
                                                      f"{fr_num(zip_go, 2)} Go compressés"),
    ("Landing", "#F28C28", f"{n_files} ZIP", "copie originale dans MinIO, empreinte SHA-256 vérifiée"),
    ("Bronze", "#B0703C", fr_int(bronze), "lignes brutes, colonnes d'origine + traçabilité"),
    ("Silver", "#0A6FD6", fr_int(silver), f"lignes nettoyées et contrôlées · {fr_int(quarantine)} en quarantaine"),
    ("Gold", "#12A37A", f"{len(GOLD_TABLES)} tables", "cube analytique Spark SQL (Delta Lake), + features et prédictions ML"),
    ("PostgreSQL", "#7A5AF8", fr_int(sum(gold_rows.values())), "lignes exportées pour Superset et le portail"),
]
html_steps = ""
for i, (title, color, n, d) in enumerate(STEPS):
    html_steps += (f'<div class="fd-step" style="--c:{color}"><div class="t">{title}</div>'
                   f'<div class="n">{n}</div><div class="d">{d}</div></div>')
    if i < len(STEPS) - 1:
        html_steps += f'<div class="fd-arrow">{plane_svg(18, "#9CC6EE", 90)}</div>'
st.markdown(f'<div class="fd-flow">{html_steps}</div>', unsafe_allow_html=True)

ok = src_rows == bronze
space()
st.caption(f"Contrôle : {fr_int(src_rows)} lignes dans les CSV sources = {fr_int(bronze)} lignes en Bronze "
           f"→ {'identique ✅' if ok else 'ÉCART ⚠️'} · Silver + quarantaine = Bronze. "
           f"Volume CSV décompressé : {fr_num(csv_go, 2)} Go.")

# ---------------- volumes par annee ----------------
space()
left, right = st.columns([3, 2])
with left:
    st.subheader("Vols par année (Silver)")
    df = pd.DataFrame([{"Année": str(y["year"]), "Vols": y["bronze_rows"] - y["quarantine_rows"]} for y in gx])
    ch = alt.Chart(df).mark_bar(cornerRadiusEnd=5, color=SKY).encode(
        x=alt.X("Année:N", title=None, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("Vols:Q", title="Vols", axis=alt.Axis(format="~s")),
        tooltip=[alt.Tooltip("Année:N"), alt.Tooltip("Vols:Q", format=",")])
    st.altair_chart(style_chart(ch, 280), width="stretch")
with right:
    st.subheader("Tables Gold")
    g = pd.DataFrame({"Table PostgreSQL": list(gold_rows), "Lignes": list(gold_rows.values())})
    st.dataframe(g, hide_index=True, width="stretch",
                 column_config={"Lignes": st.column_config.NumberColumn(format="localized")})
    st.caption("Grain : année × mois × compagnie × trajet (cube), puis par compagnie, aéroport, trajet, période.")

# ---------------- role des couches ----------------
space()
st.subheader("Rôle de chaque couche")
a, b, c = st.columns(3)
with a:
    card("Bronze", "Copie fidèle des CSV, tout en texte, avec date d'ingestion, fichier source et empreinte. "
         "Rien n'est perdu : on peut toujours retraiter.", "Traçabilité", "info")
with b:
    card("Silver", "52 colonnes typées et renommées, identifiant unique flight_id, immatriculation pseudonymisée, "
         "16 règles de validation à la transformation, puis 49 contrôles critiques Great Expectations. "
         "Les lignes invalides vont en quarantaine.", "Qualité", "ok")
with c:
    card("Gold", "Indicateurs additifs (vols, retards, annulations, minutes par cause) prêts pour l'analyse, "
         "les dashboards et le machine learning (features et prédictions des 6,9 M vols 2025).", "Décision", "warn")
st.caption("Sources : inventaire BTS (docs/data/inventory), rapport qualité (docs/quality) et PostgreSQL.")
