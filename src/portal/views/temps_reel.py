"""ESPACE DECIDEUR - Temps reel : tableau des departs du rejeu BTS avec prediction, + trafic OpenSky.

Deux sources possibles pour le tableau des departs :
  1. MODE FLUX : table public.gold_predictions_stream, ecrite par src/streaming/spark_ml_stream.py (Membre 2) :
     topic Kafka flight-events -> modele MLflow Production (Membre 3). Contrat : docs/handover/contrat_predictions_temps_reel.md
  2. MODE DEMO : tant que le flux n'existe pas, le portail rejoue lui-meme les predictions batch 2025
     (public.gold_predictions) avec une horloge simulee. Clairement signale a l'ecran.
"""
from __future__ import annotations

import html
import time

import pandas as pd
import streamlit as st

from src.portal.db import query, query_live, table_exists
from src.portal.style import ORANGE, badge, card, fr_int, fr_pct, kpi, page_header, space

page_header("Temps réel", "Tableau des départs avec prédiction du retard · trafic aérien en direct", rotate=70)

BLOCKS = ["0001-0559"] + [f"{h:02d}00-{h:02d}59" for h in range(6, 24)]   # tranches horaires BTS
RESULT_DELAY = 2   # demo : resultat reel revele 2 tranches apres le depart (arrivee simulee)

try:
    MODE = ("flux" if table_exists("gold_predictions_stream")
            else "demo" if table_exists("gold_predictions") else None)
except Exception as exc:  # base indisponible : message clair
    st.error(f"Impossible de lire PostgreSQL : {exc}")
    st.stop()

# ---------------- bandeau obligatoire (fiche : « presente comme tel ») ----------------
note = {
    "flux": "Vols reçus un par un depuis le topic Kafka flight-events, prédiction calculée en continu par le "
            "modèle MLflow « Production » (Spark Structured Streaming).",
    "demo": "Mode démo : le flux Kafka flight-events n'est pas encore en place. Le portail rejoue ici les "
            "prédictions batch 2025 du modèle (table gold_predictions) avec une horloge simulée.",
    None: "Aucune prédiction disponible pour l'instant.",
}[MODE]
st.markdown(
    f'<div class="fd-card" style="border-left:5px solid {ORANGE};margin-bottom:1rem">'
    f'<h4>Simulation contrôlée : rejeu des vols BTS 2025</h4><p>{html.escape(note)}</p>'
    f'{badge({"flux": "Mode flux", "demo": "Mode démo", None: "Aucune donnée"}[MODE], "ok" if MODE == "flux" else "warn")}'
    f'</div>',
    unsafe_allow_html=True)


# ---------------- contexte historique (tables Gold du batch, annees AVANT celle du vol) ----------------
RATE = "SUM(delayed15_flights)::float / NULLIF(SUM(flights_with_arr_status), 0)"


@st.cache_data(ttl=3600, show_spinner=False)
def context(carrier: str, origin: str, dest: str, block: str, year: int) -> dict:
    route = query(f"SELECT {RATE} AS r, SUM(flights) AS n FROM gold_performance_route "
                  "WHERE origin = %s AND dest = %s AND year < %s", (origin, dest, year)).iloc[0]
    comp = query(f"SELECT {RATE} AS r, SUM(flights) AS n FROM gold_performance_company "
                 "WHERE carrier_code = %s AND year < %s", (carrier, year)).iloc[0]
    tb = query(f"SELECT {RATE} AS r, SUM(flights) AS n FROM gold_performance_period "
               "WHERE dep_time_block = %s AND year < %s", (block, year)).iloc[0]
    allr = query(f"SELECT {RATE} AS r FROM gold_performance_company WHERE year < %s", (year,)).iloc[0]
    return {"route": route, "carrier": comp, "block": tb, "all": allr["r"]}


@st.cache_data(ttl=3600, show_spinner=False)
def city(code: str) -> str:
    df = query("SELECT MAX(airport_city) AS c FROM gold_performance_airport WHERE airport = %s", (code,))
    return df.iloc[0]["c"] or ""


def block_label(b: str) -> str:
    return "00:01–05:59" if b == "0001-0559" else f"{b[:2]}:00–{b[:2]}:59"


def block_from_hhmm(hhmm) -> str:
    """Heure prevue hhmm -> tranche horaire BTS (ex. '0815' -> '0800-0859')."""
    h = int(str(hhmm).zfill(4)[:2]) % 24
    return "0001-0559" if h < 6 else f"{h:02d}00-{h:02d}59"


@st.cache_data(ttl=300, show_spinner=False)
def has_column(table: str, column: str) -> bool:
    df = query("SELECT COUNT(*) AS n FROM information_schema.columns WHERE table_name = %s AND column_name = %s",
               (table, column))
    return int(df.iloc[0]["n"]) > 0


def status_text(pred: int) -> str:
    return "🟠 Retard probable" if int(pred) == 1 else "🟢 À l'heure"


def result_text(real) -> str:
    if real is None or pd.isna(real):
        return "✈️ En cours"
    return "⏱️ En retard" if int(real) == 1 else "✅ À l'heure"


# ---------------- chargement du tableau selon le mode ----------------
def load_board_demo(day, block: str, cur_idx: int) -> pd.DataFrame:
    df = query("""SELECT flight_id, flight_date, year, carrier_code, origin, dest, dep_time_block,
                         prob_1, prediction, arr_del15
                  FROM gold_predictions WHERE flight_date = %s AND dep_time_block = %s
                  ORDER BY carrier_code, origin, dest LIMIT 40""", (day, block))
    df["vol"] = df["carrier_code"]                      # pas de numero de vol dans gold_predictions
    df["heure"] = block_label(block)
    revealed = cur_idx - BLOCKS.index(block) >= RESULT_DELAY
    df["real"] = df["arr_del15"] if revealed else None
    return df


def refresh_demo(sel: dict) -> dict:
    """Demo : resultat reel revele quand l'horloge a depasse l'arrivee simulee du vol."""
    sel = dict(sel)
    passed = st.session_state["fd_block"] - BLOCKS.index(sel["dep_time_block"]) >= RESULT_DELAY
    sel["real"] = sel["arr_del15"] if passed else None
    return sel


def refresh_flux(sel: dict) -> dict:
    """Flux : relit le vol (le resultat reel peut etre arrive entre-temps, si la colonne existe)."""
    sel = dict(sel)
    if has_column("gold_predictions_stream", "arr_del15"):
        df = query_live("SELECT arr_del15 FROM gold_predictions_stream WHERE flight_id = %s "
                        "ORDER BY predicted_at DESC LIMIT 1", (sel["flight_id"],))
        if not df.empty:
            sel["real"] = df.iloc[0]["arr_del15"]
    return sel


def load_board_flux() -> pd.DataFrame:
    real = "arr_del15" if has_column("gold_predictions_stream", "arr_del15") else "NULL::int AS arr_del15"
    df = query_live(f"""SELECT flight_id, flight_date, year, carrier_code, flight_number, origin, dest,
                               crs_dep_time, prob_1, prediction, {real}, predicted_at
                        FROM gold_predictions_stream ORDER BY predicted_at DESC LIMIT 40""")
    if df.empty:
        return df
    df["vol"] = df["carrier_code"] + " " + df["flight_number"].astype(str)
    hhmm = df["crs_dep_time"].astype(str).str.zfill(4)
    df["heure"] = hhmm.str[:2] + ":" + hhmm.str[2:]
    df["dep_time_block"] = hhmm.map(block_from_hhmm)    # tranche au format BTS (contexte historique)
    df["real"] = df["arr_del15"]
    return df


def show_board(df: pd.DataFrame, key: str, refresh=None) -> None:
    """Tableau des departs + fiche du vol selectionne."""
    if df.empty:
        st.info("Aucun départ sur cette tranche horaire.")
    df = df.reset_index(drop=True)
    view = pd.DataFrame({
        "Heure prévue": df["heure"], "Vol": df["vol"],
        "Trajet": df["origin"] + " → " + df["dest"],
        "Risque de retard": df["prob_1"].astype(float),
        "Prédiction": df["prediction"].map(status_text),
        "Résultat réel": df["real"].map(result_text) if "real" in df else "✈️ En cours",
    })
    ev = None if df.empty else st.dataframe(view, hide_index=True, width="stretch", height=min(420, 38 + 35 * len(view)),
                      on_select="rerun", selection_mode="single-row", key=key,
                      column_config={"Risque de retard": st.column_config.ProgressColumn(
                          format="percent", min_value=0, max_value=1)})
    rows = ev.selection.rows if ev and ev.selection else []
    if rows:
        st.session_state["fd_selected"] = df.iloc[rows[0]].to_dict()
    sel = st.session_state.get("fd_selected")
    # la fiche suit le vol choisi ; resultat mis a jour s'il est maintenant connu
    if sel is not None:
        match = df[df["flight_id"] == sel["flight_id"]] if not df.empty else df
        if not match.empty:
            sel = match.iloc[0].to_dict()
        elif refresh is not None:          # le vol a quitte le tableau : on suit son resultat
            sel = refresh(sel)
        show_flight(sel)
    else:
        st.caption("👆 Cliquez sur un vol pour afficher sa fiche de prédiction.")


def show_flight(f: dict) -> None:
    space()
    st.subheader(f"Vol {f['vol']} · {f['origin']} → {f['dest']}")
    st.caption(f"{city(f['origin'])} → {city(f['dest'])} · départ prévu {f['heure']} · "
               f"{pd.to_datetime(f['flight_date']).strftime('%d/%m/%Y')}")
    c1, c2, c3 = st.columns(3)
    with c1:
        kpi("Probabilité de retard", fr_pct(f["prob_1"]), "estimée par le modèle")
    with c2:
        kpi("Décision du modèle", "Retard" if int(f["prediction"]) == 1 else "À l'heure", "seuil du modèle")
    with c3:
        real = f.get("real")
        if real is None or pd.isna(real):
            kpi("Résultat réel", "En cours", "connu après l'arrivée")
        else:
            ok = int(real) == int(f["prediction"])
            kpi("Résultat réel", "En retard" if int(real) == 1 else "À l'heure",
                "✅ prédiction correcte" if ok else "❌ prédiction incorrecte")

    ctx = context(f["carrier_code"], f["origin"], f["dest"], f["dep_time_block"], int(f["year"]))
    st.markdown("**Contexte historique** (vols des années précédentes, tables Gold)")
    d1, d2, d3, d4 = st.columns(4)
    for col, (label, item) in zip((d1, d2, d3), (("Ce trajet", ctx["route"]), (f"Compagnie {f['carrier_code']}",
                                                 ctx["carrier"]), ("Cette tranche horaire", ctx["block"]))):
        with col:
            if item["r"] is None or pd.isna(item["r"]):
                kpi(label, "–", "pas d'historique")
            else:
                kpi(label, fr_pct(item["r"]), f"{fr_int(item['n'])} vols")
    with d4:
        kpi("Moyenne nationale", fr_pct(ctx["all"]) if ctx["all"] is not None else "–", "toutes compagnies")


# ---------------- affichage ----------------
if MODE is None:
    card("En attente des prédictions",
         "Ni le flux (gold_predictions_stream) ni les prédictions batch (gold_predictions) ne sont "
         "disponibles dans PostgreSQL.", "Données à fournir", "warn")

elif MODE == "flux":
    st.subheader("Tableau des départs · derniers vols reçus")

    @st.fragment(run_every="5s")
    def board_flux() -> None:
        n = query_live("SELECT COUNT(*) AS n, MAX(predicted_at) AS last FROM gold_predictions_stream").iloc[0]
        st.caption(f"{fr_int(n['n'])} vols prédits depuis le début du flux · dernier : {str(n['last'] or '–')[:19]} "
                   "· actualisation toutes les 5 s")
        show_board(load_board_flux(), "board_flux", refresh_flux)
    board_flux()
    st.caption("Vols BTS 2025 réels rejoués dans l'ordre de leur horaire prévu (src/streaming/producer_bts_replay.py), "
               "puis notés en continu par le modèle MLflow en Production. Le résultat réel est le vrai statut "
               "du vol (arr_del15), affiché pour comparer prédiction et réalité.")

else:  # ---------- mode demo : horloge simulee pilotee par l'utilisateur ----------
    bounds = query("SELECT MIN(flight_date) AS d0, MAX(flight_date) AS d1 FROM gold_predictions").iloc[0]
    ss = st.session_state
    ss.setdefault("fd_day", bounds["d0"])
    ss.setdefault("fd_block", BLOCKS.index("0600-0659"))
    ss.setdefault("fd_play", False)

    c1, c2, c3, c4, c5 = st.columns([1.4, 1, 1, 1, 1])
    with c1:
        day = st.date_input("Journée rejouée", value=ss["fd_day"], min_value=bounds["d0"],
                            max_value=bounds["d1"], format="DD/MM/YYYY")
        if day != ss["fd_day"]:
            ss["fd_day"], ss["fd_block"], ss["fd_selected"] = day, BLOCKS.index("0600-0659"), None
    with c2:
        st.write("")
        if st.button("⏸ Pause" if ss["fd_play"] else "▶ Lecture", width="stretch"):
            ss["fd_play"], ss["fd_last_tick"] = not ss["fd_play"], time.time()
    with c3:
        st.write("")
        if st.button("⏭ Heure suivante", width="stretch") and ss["fd_block"] < len(BLOCKS) - 1:
            ss["fd_block"] += 1
    with c4:
        st.write("")
        if st.button("⟲ Recommencer", width="stretch"):
            ss["fd_block"], ss["fd_selected"] = BLOCKS.index("0600-0659"), None
    with c5:
        st.write("")
        st.caption("Lecture : +1 heure toutes les 10 s")

    @st.fragment(run_every="10s")
    def board_demo() -> None:
        # +1 tranche horaire toutes les 10 s de lecture (un clic ailleurs ne fait pas avancer l'horloge)
        now = time.time()
        if ss["fd_play"] and now - ss.get("fd_last_tick", now) >= 9.5:
            ss["fd_last_tick"] = now
            if ss["fd_block"] < len(BLOCKS) - 1:
                ss["fd_block"] += 1
            else:
                ss["fd_play"] = False
        block = BLOCKS[ss["fd_block"]]
        day_n = query("SELECT COUNT(*) AS n, AVG(prediction::float) AS p FROM gold_predictions "
                      "WHERE flight_date = %s", (ss["fd_day"],)).iloc[0]
        k1, k2, k3, k4 = st.columns(4)
        with k1:
            kpi("Heure simulée", block_label(block), pd.to_datetime(ss["fd_day"]).strftime("%d/%m/%Y"))
        with k2:
            kpi("Vols ce jour-là", fr_int(day_n["n"] or 0), "prédits par le modèle")
        with k3:
            kpi("Annoncés en retard", fr_pct(day_n["p"] or 0), "décision du modèle")
        with k4:
            kpi("Lecture", "En cours" if ss["fd_play"] else "En pause", "horloge simulée")
        space()
        st.subheader(f"Tableau des départs · {block_label(block)}")
        show_board(load_board_demo(ss["fd_day"], block, ss["fd_block"]), f"board_demo_{ss['fd_block']}",
                   refresh_demo)

    board_demo()
    st.caption("En mode démo, le numéro de vol et l'heure exacte ne sont pas disponibles (gold_predictions ne "
               "contient que la compagnie et la tranche horaire). Le résultat réel s'affiche deux heures après "
               "le départ simulé. Le modèle surestime le risque (≈ 42 % de vols annoncés en retard contre ≈ 19 % "
               "en réalité, voir docs/handover/transmission_M3_ml.md) : lire la probabilité avec prudence.")

# ---------------- trafic reel OpenSky (contexte) ----------------
space()
st.subheader("Trafic aérien réel (OpenSky)")
if not table_exists("gold_flights_live"):
    card("En attente du flux OpenSky",
         "La table gold_flights_live n'existe pas encore dans la base commune flightdelay. Elle est alimentée par "
         "le pipeline streaming de Hajar (Membre 2).", "Données à fournir", "warn")
else:
    @st.fragment(run_every="30s")
    def opensky() -> None:
        k = query_live("""SELECT COUNT(DISTINCT icao24) AS aircraft, COUNT(DISTINCT origin_country) AS countries,
                                 MAX(ingestion_time) AS last_ts FROM gold_flights_live""").iloc[0]
        pos = query_live("""SELECT DISTINCT ON (icao24) icao24, latitude, longitude
                            FROM gold_flights_live WHERE latitude IS NOT NULL AND longitude IS NOT NULL
                            ORDER BY icao24, ingestion_time DESC LIMIT 5000""")
        left, right = st.columns([3, 1])
        with left:
            if pos.empty:
                st.info("Aucune position reçue pour l'instant.")
            else:
                pos[["latitude", "longitude"]] = pos[["latitude", "longitude"]].astype(float)
                st.map(pos, latitude="latitude", longitude="longitude", color="#0A6FD6", size=2500, height=360)
        with right:
            kpi("Avions suivis", fr_int(k["aircraft"] or 0), "identifiants icao24")
            space()
            kpi("Pays", fr_int(k["countries"] or 0), "d'immatriculation")
            space()
            ts = str(k["last_ts"] or "")[:19]
            kpi("Dernière réception", ts[11:19] or "–", ts[:10] or "")
    opensky()
    st.caption("OpenSky donne la position des avions, mais ni le trajet ni l'horaire prévu : ces vols servent au "
               "suivi du trafic, pas à la prédiction (fiche, section 3).")

# ---------------- meteo reelle METAR (contexte) ----------------
STATIONS = {"GMMN": "Casablanca", "GMME": "Rabat", "GMMX": "Marrakech"}
WX = {"TS": "orage", "RA": "pluie", "DZ": "bruine", "SN": "neige", "FG": "brouillard", "BR": "brume",
      "HZ": "brume sèche", "DU": "poussière", "SA": "sable", "SH": "averses"}


def metar_conditions(wx, raw) -> str:
    """Traduit le code meteo METAR (wxString) en francais ; CAVOK = ciel degage."""
    wx = str(wx or "").strip()
    if wx and wx.lower() != "none":
        found = [label for code, label in WX.items() if code in wx]
        if found:
            return ", ".join(dict.fromkeys(found)).capitalize()
    return "Ciel dégagé" if "CAVOK" in str(raw or "") else "Pas de phénomène signalé"


def metar_wind(wdir, wspd) -> str:
    try:
        kmh = round(float(wspd) * 1.852)
    except (TypeError, ValueError):
        return "–"
    try:
        return f"{kmh} km/h · {int(float(wdir))}°"
    except (TypeError, ValueError):
        return f"{kmh} km/h · variable"


def metar_visibility(visib) -> str:
    v = str(visib or "").strip()
    if v.endswith("+"):
        return "10 km ou plus"
    try:
        return f"{float(v) * 1.609:.1f} km".replace(".", ",")
    except ValueError:
        return "–"


space()
st.subheader("Météo réelle des aéroports (METAR)")
if not table_exists("gold_weather_live"):
    card("En attente du flux METAR",
         "La table gold_weather_live n'existe pas encore. Elle est alimentée par producer_metar.py puis "
         "spark_metar.py (Aviation Weather Center).", "Données à fournir", "warn")
else:
    @st.fragment(run_every="60s")
    def metar() -> None:
        df = query_live("""SELECT DISTINCT ON ("icaoId") "icaoId" AS station, temp, wdir, wspd, visib,
                                  "wxString" AS wx, "rawOb" AS raw, ingestion_time
                           FROM gold_weather_live ORDER BY "icaoId", ingestion_time DESC""")
        if df.empty:
            st.info("Aucune observation reçue pour l'instant.")
            return
        cols = st.columns(len(df))
        for col, (_, r) in zip(cols, df.iterrows()):
            with col:
                name = STATIONS.get(r["station"], r["station"])
                temp = "–" if pd.isna(r["temp"]) else f"{float(r['temp']):.0f} °C"
                kpi(f"{name} · {r['station']}", temp, metar_conditions(r["wx"], r["raw"]))
                st.caption(f"Vent {metar_wind(r['wdir'], r['wspd'])} · visibilité {metar_visibility(r['visib'])}")
        last = str(df["ingestion_time"].max() or "")[:19]
        st.caption(f"Dernière observation reçue : {last}")
    metar()
    st.caption("Observations réelles de l'Aviation Weather Center, mises à jour toutes les 5 minutes. "
               "La météo sert ici de contexte : l'intégrer au modèle est une perspective du projet.")

space()
st.link_button("Ouvrir Grafana (monitoring détaillé du flux)", "http://localhost:3000", icon=":material/open_in_new:")
