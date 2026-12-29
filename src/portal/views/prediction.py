"""ESPACE DECIDEUR - Prediction du risque de retard (table gold_predictions, Membre 3)."""
from __future__ import annotations

import json
from pathlib import Path

import altair as alt
import streamlit as st

from src.portal.db import query, table_exists
from src.portal.style import ORANGE, SKY, card, fr_int, fr_num, fr_pct, kpi, page_header, space, style_chart

REPO = Path(__file__).resolve().parents[3]
MODEL_REPORT = REPO / "reports" / "ml" / "registered_model.json"

page_header("Prédiction des retards", "Risque de retard ≥ 15 min à l'arrivée, estimé par le modèle Spark MLlib",
            rotate=20)

try:
    has_predictions = table_exists("gold_predictions")
except Exception as exc:  # base indisponible : message clair
    st.error(f"Impossible de lire PostgreSQL : {exc}")
    st.stop()
if not has_predictions:
    card("En attente des prédictions",
         "La table gold_predictions n'existe pas encore dans PostgreSQL. Elle est produite par le pipeline ML "
         "de Wissal (Membre 3) : python -m src.ml.run_ml --steps predict.", "Données à fournir", "warn")
    st.stop()

# ---------------- modele en production ----------------
years = query("SELECT DISTINCT year FROM gold_predictions ORDER BY year")["year"].astype(int).tolist()
m = json.loads(MODEL_REPORT.read_text(encoding="utf-8")) if MODEL_REPORT.exists() else None

# matrice de confusion calculee sur les vols dont le resultat reel est connu
cm = query("""
SELECT SUM(CASE WHEN prediction = 1 AND arr_del15 = 1 THEN 1 ELSE 0 END) AS tp,
       SUM(CASE WHEN prediction = 1 AND arr_del15 = 0 THEN 1 ELSE 0 END) AS fp,
       SUM(CASE WHEN prediction = 0 AND arr_del15 = 1 THEN 1 ELSE 0 END) AS fn,
       SUM(CASE WHEN prediction = 0 AND arr_del15 = 0 THEN 1 ELSE 0 END) AS tn,
       COUNT(*) AS n
FROM gold_predictions WHERE arr_del15 IS NOT NULL""").iloc[0]
tp, fp, fn, tn = (float(cm[x] or 0) for x in ("tp", "fp", "fn", "tn"))
precision = tp / (tp + fp) if tp + fp else 0.0
recall = tp / (tp + fn) if tp + fn else 0.0
f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi("Vols prédits", fr_int(cm["n"]), "année(s) " + ", ".join(map(str, years)))
with c2:
    kpi("Précision", fr_pct(precision), "vols annoncés en retard qui l'ont été")
with c3:
    kpi("Rappel", fr_pct(recall), "retards réels détectés")
with c4:
    kpi("F1", fr_num(f1, 3), (f"{m['model_name']} v{m['version']} · {m['stage']}" if m else "modèle"))
st.caption("Indicateurs recalculés sur les prédictions comparées aux retards réels. "
           "La comparaison détaillée des modèles (régression logistique, GBT, AUC) est dans MLflow.")

# ---------------- risque par compagnie / tranche horaire ----------------
space()
left, right = st.columns(2)
with left:
    st.subheader("Risque moyen par compagnie")
    c = query("""SELECT carrier_code, AVG(prob_1) AS risk, COUNT(*) AS flights FROM gold_predictions
                 GROUP BY carrier_code HAVING COUNT(*) >= 1000 ORDER BY risk DESC""")
    c["risk"] = c["risk"].astype(float)
    ch = alt.Chart(c).mark_bar(cornerRadiusEnd=4, color=SKY).encode(
        y=alt.Y("carrier_code:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
        x=alt.X("risk:Q", title="Probabilité moyenne de retard", axis=alt.Axis(format="%")),
        tooltip=[alt.Tooltip("carrier_code:N", title="Compagnie"), alt.Tooltip("flights:Q", title="Vols", format=","),
                 alt.Tooltip("risk:Q", title="Risque moyen", format=".1%")])
    st.altair_chart(style_chart(ch, max(220, 22 * len(c))), width="stretch")
with right:
    st.subheader("Risque moyen par heure de départ")
    t = query("""SELECT dep_time_block, AVG(prob_1) AS risk, COUNT(*) AS flights FROM gold_predictions
                 GROUP BY dep_time_block ORDER BY dep_time_block""")
    t["risk"] = t["risk"].astype(float)
    ch = alt.Chart(t).mark_area(line={"color": ORANGE}, color=alt.Gradient(
        gradient="linear", stops=[alt.GradientStop(color="#FFFFFF", offset=0),
                                  alt.GradientStop(color="#FBD3AE", offset=1)], x1=1, x2=1, y1=1, y2=0)).encode(
        x=alt.X("dep_time_block:O", title="Tranche horaire", axis=alt.Axis(labelAngle=-60)),
        y=alt.Y("risk:Q", title="Probabilité moyenne", axis=alt.Axis(format="%")),
        tooltip=[alt.Tooltip("dep_time_block:O", title="Tranche"), alt.Tooltip("risk:Q", title="Risque", format=".1%"),
                 alt.Tooltip("flights:Q", title="Vols", format=",")])
    st.altair_chart(style_chart(ch, 260), width="stretch")

# ---------------- recherche de vols ----------------
space()
st.subheader("Rechercher des vols à risque")
bounds = query("SELECT MIN(flight_date) AS d0, MAX(flight_date) AS d1 FROM gold_predictions").iloc[0]
f1c, f2c, f3c, f4c = st.columns([1.3, 1, 1, 1])
with f1c:
    day = st.date_input("Date du vol", value=bounds["d1"], min_value=bounds["d0"], max_value=bounds["d1"],
                        format="DD/MM/YYYY")
with f2c:
    orig = st.text_input("Départ (code IATA)", placeholder="ex. ATL").strip().upper()
with f3c:
    dest = st.text_input("Arrivée (code IATA)", placeholder="ex. JFK").strip().upper()
with f4c:
    carr = st.text_input("Compagnie (code)", placeholder="ex. DL").strip().upper()

where, params = ["flight_date = %s"], [day]
for col, val in (("origin", orig), ("dest", dest), ("carrier_code", carr)):
    if val:
        where.append(f"{col} = %s")
        params.append(val)
res = query(f"""SELECT flight_date, carrier_code, origin, dest, dep_time_block, prob_1, prediction, arr_del15
                FROM gold_predictions WHERE {' AND '.join(where)}
                ORDER BY prob_1 DESC LIMIT 200""", tuple(params))
if res.empty:
    st.info("Aucun vol pour ces critères.")
else:
    res["prob_1"] = res["prob_1"].astype(float)
    res["prediction"] = res["prediction"].map({1: "Retard probable", 0: "À l'heure probable"})
    res["arr_del15"] = res["arr_del15"].map({1: "En retard", 0: "À l'heure"}).fillna("Inconnu")
    st.dataframe(res, hide_index=True, width="stretch", column_config={
        "flight_date": st.column_config.DateColumn("Date", format="DD/MM/YYYY"),
        "carrier_code": "Compagnie", "origin": "Départ", "dest": "Arrivée",
        "dep_time_block": "Tranche horaire",
        "prob_1": st.column_config.ProgressColumn("Risque de retard", format="percent", min_value=0, max_value=1),
        "prediction": "Prédiction du modèle", "arr_del15": "Résultat réel"})
    st.caption(f"{len(res)} vol(s) affiché(s), triés du plus risqué au moins risqué (200 au maximum).")

space()
st.link_button("Ouvrir MLflow (expériences et registre des modèles)", "http://localhost:5000",
               icon=":material/open_in_new:")
