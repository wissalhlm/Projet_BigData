"""ESPACE DECIDEUR - Analyse historique, avec filtres (tables Gold du batch, Membre 1)."""
from __future__ import annotations

import altair as alt
import pandas as pd
import streamlit as st

from src.portal.db import query
from src.portal.style import NAVY, ORANGE, SKY, fr_int, fr_num, fr_pct, kpi, page_header, space, style_chart

page_header("Analyse historique", "Retards des vols BTS 2020–2025 par période, compagnie, aéroport et cause")

CAUSES = {
    "carrier_delay_min": "Compagnie",
    "weather_delay_min": "Météo",
    "nas_delay_min": "Système aérien (NAS)",
    "security_delay_min": "Sûreté",
    "late_aircraft_delay_min": "Avion précédent en retard",
}
DAYS = {1: "Lun", 2: "Mar", 3: "Mer", 4: "Jeu", 5: "Ven", 6: "Sam", 7: "Dim"}

try:
    years_all = query("SELECT DISTINCT year FROM gold_performance_company ORDER BY year")["year"].astype(int).tolist()
    carriers_all = query("SELECT carrier_code, SUM(flights) AS f FROM gold_performance_company "
                         "GROUP BY carrier_code ORDER BY f DESC")["carrier_code"].tolist()
    airports_all = query("SELECT airport, MAX(airport_city) AS city, SUM(flights) AS f FROM gold_performance_airport "
                         "WHERE role = 'depart' GROUP BY airport ORDER BY f DESC")
except Exception as exc:
    st.error(f"Impossible de lire les tables Gold dans PostgreSQL : {exc}")
    st.stop()

# ---------------- filtres ----------------
f1, f2, f3 = st.columns([1.2, 1.6, 1.4])
with f1:
    years = st.multiselect("Années", years_all, default=years_all)
with f2:
    carriers = st.multiselect("Compagnies (code BTS)", carriers_all, placeholder="Toutes les compagnies")
with f3:
    labels = ["Tous les aéroports"] + [f"{r.airport} – {r.city}" for r in airports_all.itertuples()]
    choice = st.selectbox("Aéroport de départ", labels)
    origin = None if choice == labels[0] else choice.split(" – ")[0]

if not years:
    st.info("Choisissez au moins une année.")
    st.stop()

where, params = ["year = ANY(%s)"], [years]
if carriers:
    where.append("carrier_code = ANY(%s)")
    params.append(carriers)
if origin:
    where.append("origin = %s")
    params.append(origin)
W, P = " AND ".join(where), tuple(params)

RATE = ("SUM(delayed15_flights)::float / NULLIF(SUM(flights_with_arr_status), 0)")

# ---------------- KPI de la selection ----------------
k = query(f"""SELECT SUM(flights) AS flights, {RATE} AS delay_rate,
                     SUM(sum_arr_delay_min)::float / NULLIF(SUM(n_arr_delay), 0) AS avg_delay,
                     SUM(cancelled_flights)::float / NULLIF(SUM(flights), 0) AS cancel_rate
              FROM gold_flight_performance_cube WHERE {W}""", P).iloc[0]
if not k["flights"]:
    st.warning("Aucun vol pour cette sélection.")
    st.stop()

space()
c1, c2, c3, c4 = st.columns(4)
with c1:
    kpi("Vols", fr_int(k["flights"]), "dans la sélection")
with c2:
    kpi("Taux de retard", fr_pct(k["delay_rate"]), "arrivée ≥ 15 min")
with c3:
    kpi("Retard moyen", f"{fr_num(k['avg_delay'])} min", "à l'arrivée")
with c4:
    kpi("Taux d'annulation", fr_pct(k["cancel_rate"], 2), "vols programmés")

# ---------------- evolution mensuelle ----------------
space()
st.subheader("Évolution mensuelle")
m = query(f"""SELECT year, month, SUM(flights) AS flights, {RATE} AS delay_rate
              FROM gold_flight_performance_cube WHERE {W} GROUP BY year, month ORDER BY year, month""", P)
m["periode"] = pd.to_datetime(dict(year=m["year"].astype(int), month=m["month"].astype(int), day=1))
m["delay_rate"] = m["delay_rate"].astype(float)
base = alt.Chart(m).encode(x=alt.X("periode:T", title=None, axis=alt.Axis(format="%Y", tickCount="year")))
bars = base.mark_bar(color="#CFE4F8", opacity=.9).encode(
    y=alt.Y("flights:Q", title="Vols", axis=alt.Axis(format="~s")),
    tooltip=[alt.Tooltip("periode:T", title="Mois", format="%m/%Y"), alt.Tooltip("flights:Q", title="Vols", format=",")])
line = base.mark_line(color=ORANGE, strokeWidth=2.5, point=alt.OverlayMarkDef(size=18, color=ORANGE)).encode(
    y=alt.Y("delay_rate:Q", title="Taux de retard", axis=alt.Axis(format="%", titleColor=ORANGE)),
    tooltip=[alt.Tooltip("periode:T", title="Mois", format="%m/%Y"),
             alt.Tooltip("delay_rate:Q", title="Taux de retard", format=".1%")])
st.altair_chart(style_chart(alt.layer(bars, line).resolve_scale(y="independent"), 300), width="stretch")

# ---------------- compagnies & aeroports ----------------
left, right = st.columns(2)
with left:
    st.subheader("Taux de retard par compagnie")
    c = query(f"""SELECT carrier_code, SUM(flights) AS flights, {RATE} AS delay_rate
                  FROM gold_flight_performance_cube WHERE {W}
                  GROUP BY carrier_code HAVING SUM(flights) >= 1000 ORDER BY delay_rate DESC""", P)
    c["delay_rate"] = c["delay_rate"].astype(float)
    ch = alt.Chart(c).mark_bar(cornerRadiusEnd=4, color=SKY).encode(
        y=alt.Y("carrier_code:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
        x=alt.X("delay_rate:Q", title="Taux de retard", axis=alt.Axis(format="%")),
        tooltip=[alt.Tooltip("carrier_code:N", title="Compagnie"), alt.Tooltip("flights:Q", title="Vols", format=","),
                 alt.Tooltip("delay_rate:Q", title="Taux de retard", format=".1%")])
    st.altair_chart(style_chart(ch, max(220, 22 * len(c))), width="stretch")
    st.caption("Compagnies avec au moins 1 000 vols dans la sélection.")
with right:
    dim, title = (("dest", "Top 10 des destinations les plus en retard") if origin
                  else ("origin", "Top 10 des aéroports de départ les plus en retard"))
    st.subheader(title)
    min_flights = 1000 if origin else 10000   # meme seuil que Superset pour le top des aeroports de depart
    a = query(f"""SELECT {dim} AS airport, SUM(flights) AS flights, {RATE} AS delay_rate
                  FROM gold_flight_performance_cube WHERE {W}
                  GROUP BY {dim} HAVING SUM(flights) >= {min_flights} ORDER BY delay_rate DESC LIMIT 10""", P)
    a["delay_rate"] = a["delay_rate"].astype(float)
    ch = alt.Chart(a).mark_bar(cornerRadiusEnd=4, color=ORANGE).encode(
        y=alt.Y("airport:N", sort="-x", title=None, axis=alt.Axis(labelOverlap=False)),
        x=alt.X("delay_rate:Q", title="Taux de retard", axis=alt.Axis(format="%")),
        tooltip=[alt.Tooltip("airport:N", title="Aéroport"), alt.Tooltip("flights:Q", title="Vols", format=","),
                 alt.Tooltip("delay_rate:Q", title="Taux de retard", format=".1%")])
    st.altair_chart(style_chart(ch, 260), width="stretch")
    st.caption(f"Aéroports avec au moins {fr_int(min_flights)} vols dans la sélection"
               + (" (même règle que Superset)." if not origin else "."))

# ---------------- causes & heatmap ----------------
left, right = st.columns(2)
with left:
    st.subheader("Causes des retards")
    s = query("SELECT " + ", ".join(f"SUM({col}) AS {col}" for col in CAUSES) +
              f" FROM gold_flight_performance_cube WHERE {W}", P).iloc[0]
    cz = pd.DataFrame({"cause": list(CAUSES.values()), "minutes": [float(s[col] or 0) for col in CAUSES]})
    cz["part"] = cz["minutes"] / cz["minutes"].sum()
    ch = alt.Chart(cz).mark_arc(innerRadius=70, cornerRadius=4).encode(
        theta="minutes:Q",
        color=alt.Color("cause:N", title=None, scale=alt.Scale(range=[SKY, "#5AB0F5", NAVY, "#9DB4CC", ORANGE])),
        tooltip=[alt.Tooltip("cause:N", title="Cause"), alt.Tooltip("part:Q", title="Part", format=".1%")])
    st.altair_chart(style_chart(ch, 280), width="stretch")
    st.caption("Part des minutes de retard déclarées par cause (vols en retard ≥ 15 min).")
with right:
    st.subheader("Jour × heure de départ")
    h = query(f"""SELECT day_of_week, dep_time_block, {RATE} AS delay_rate, SUM(flights) AS flights
                  FROM gold_performance_period WHERE year = ANY(%s)
                  GROUP BY day_of_week, dep_time_block""", (years,))
    h["jour"] = h["day_of_week"].astype(int).map(DAYS)
    h["delay_rate"] = h["delay_rate"].astype(float)
    ch = alt.Chart(h).mark_rect(cornerRadius=2).encode(
        x=alt.X("dep_time_block:O", title="Tranche horaire de départ", axis=alt.Axis(labelAngle=-60)),
        y=alt.Y("jour:O", sort=list(DAYS.values()), title=None),
        color=alt.Color("delay_rate:Q", title="Retard", scale=alt.Scale(range=["#EAF4FE", SKY, ORANGE]),
                        legend=alt.Legend(format="%")),
        tooltip=[alt.Tooltip("jour:O", title="Jour"), alt.Tooltip("dep_time_block:O", title="Tranche"),
                 alt.Tooltip("delay_rate:Q", title="Taux de retard", format=".1%"),
                 alt.Tooltip("flights:Q", title="Vols", format=",")])
    st.altair_chart(style_chart(ch, 280), width="stretch")
    st.caption("Filtre « années » uniquement : cette table Gold n'a pas le détail compagnie / aéroport.")

space()
st.link_button("Ouvrir le dashboard Superset complet « Performance des vols »", "http://localhost:8088",
               icon=":material/open_in_new:")
