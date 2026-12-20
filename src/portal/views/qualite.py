"""COULISSES - Qualite des donnees : resultats Great Expectations sur la table Silver (Membre 1)."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import streamlit as st

from src.portal.style import badge, card, fr_int, kpi, page_header, space

REPO = Path(__file__).resolve().parents[3]
GX_RESULTS = REPO / "docs" / "quality" / "gx_silver_results.json"

# explication des signaux de surveillance (docs/data/bts_inventory_findings.md, section 8)
EXPLAIN = {
    "arr_delay_min": "retard réel de plusieurs jours (vol reporté) : valeur rare mais vraie, conservée",
    "dep_delay_min": "retard réel de plusieurs jours (vol reporté) : valeur rare mais vraie, conservée",
    "taxi_out_min": "roulage très long (attente au sol, météo) : valeur rare mais vraie, conservée",
    "taxi_in_min": "roulage très long à l'arrivée : valeur rare mais vraie, conservée",
    "arr_del15": "vols annulés ou déroutés sans statut d'arrivée, très nombreux en 2020 (crise sanitaire)",
}

page_header("Qualité des données", "Contrôles Great Expectations 1.25.0 sur la table Silver, année par année",
            rotate=10)

if not GX_RESULTS.exists():
    st.error("Rapport qualité introuvable : docs/quality/gx_silver_results.json.")
    st.stop()
gx = json.loads(GX_RESULTS.read_text(encoding="utf-8"))

rows, issues = [], []
for y in gx:
    crit, surv = y["critique"]["details"], y["surveillance"]["details"]
    c_ok, s_ok = sum(e["success"] for e in crit), sum(e["success"] for e in surv)
    rows.append({"Année": str(y["year"]), "Bronze": y["bronze_rows"], "Quarantaine": y["quarantine_rows"],
                 "Silver": y["bronze_rows"] - y["quarantine_rows"],
                 "Critiques": f"{c_ok}/{len(crit)}", "Surveillance": f"{s_ok}/{len(surv)}",
                 "Statut": "Réussi" if y["critique"]["success"] else "Échec"})
    for e in surv + crit:
        if not e["success"]:
            issues.append({"Année": str(y["year"]), "Contrôle": e["expectation"], "Colonne": e["column"],
                           "Valeurs inattendues": e["unexpected_count"],
                           "Exemples": ", ".join(map(str, e["partial_unexpected"][:5])),
                           "Explication": EXPLAIN.get(e["column"], "à examiner")})

n_crit = sum(len(y["critique"]["details"]) for y in gx)
crit_ok = sum(e["success"] for y in gx for e in y["critique"]["details"])
all_ok = all(y["critique"]["success"] for y in gx)

c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi("Contrôles critiques", f"{crit_ok}/{n_crit}", f"{len(gx)} années × {len(gx[0]['critique']['details'])}")
with c2:
    kpi("Verdict", "Réussi" if all_ok else "Échec", "contrat de la table Silver")
with c3:
    kpi("Lignes en quarantaine", fr_int(sum(y["quarantine_rows"] for y in gx)), "rejetées par les règles")
with c4:
    kpi("Signaux de surveillance", fr_int(len(issues)), "valeurs inhabituelles à expliquer")

space()
st.subheader("Résultats par année")
st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", column_config={
    "Bronze": st.column_config.NumberColumn(format="localized"),
    "Quarantaine": st.column_config.NumberColumn(format="localized"),
    "Silver": st.column_config.NumberColumn(format="localized")})

space()
a, b = st.columns(2)
with a:
    card("Suite critique (bloquante)", items=[
        "Colonnes attendues et nombre de lignes = Bronze − quarantaine",
        "flight_id unique, champs obligatoires renseignés",
        "Formats : dates, heures HHMM, codes aéroport, indicateurs 0/1"],
         badge="Doit être réussie à 100 %", badge_kind="ok")
with b:
    card("Suite de surveillance (non bloquante)", items=[
        "Valeurs extrêmes : retards, durées de roulage, distances",
        "Valeurs manquantes inhabituelles",
        "Chaque signal est examiné puis expliqué"], badge="Signale sans bloquer", badge_kind="warn")

if issues:
    space()
    st.subheader("Signaux examinés")
    st.dataframe(pd.DataFrame(issues), hide_index=True, width="stretch")
st.markdown(badge("Rapport : docs/quality/gx_silver_report.md", "info"), unsafe_allow_html=True)
