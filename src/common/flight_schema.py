"""
Schema commun des vols (couche SILVER) - FlightDelay Analytics.

[TACHE COMMUNE M1 + M2 + M3 - PART M1] : proposition de Samia (Membre 1), construite
a partir des VRAIES colonnes BTS (docs/data/inventory/bts_columns_inventory.csv,
109 colonnes identiques sur les 72 fichiers 2020-2025).
A completer / valider par Hajar (streaming) et Wissal (ML).

Ce module ne depend pas de Spark pour etre importe : Hajar peut l'utiliser dans un
producteur Kafka en Python pur (noms, types, flight_id).

Contenu :
  - SILVER_FIELDS  : colonnes Silver (nom canonique, colonne BTS source, type, obligatoire,
                     connue avant le depart, description)
  - flight_id      : definition unique, en Python (flight_id_py) et en Spark (flight_id_col)
  - VALIDATION_RULES : regles de qualite (quarantaine + Great Expectations)

    python -m src.common.flight_schema > docs/data/silver_schema.md   # documentation
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass

SCHEMA_VERSION = "0.2.0-proposition-M1"


@dataclass(frozen=True)
class FieldSpec:
    name: str                 # nom canonique Silver (snake_case)
    source: str | None        # colonne BTS d'origine (None = colonne derivee ou technique)
    dtype: str                # type Spark : string, int, double, date, timestamp
    required: bool            # obligatoire : une valeur vide envoie la ligne en quarantaine
    known_before_departure: bool | None  # utilisable comme feature ML ? (None = technique)
    description: str


# --------------------------------------------------------------------------------------
# 1. Colonnes Silver
#    Les minutes BTS sont publiees sous forme "12.00" : type double (aucune perte).
#    Les indicateurs "0.00"/"1.00" deviennent des entiers 0/1.
#    Les heures hhmm restent du TEXTE sur 4 caracteres ("0856", "2400") : voir notebook 1.4.
#    "2400" = minuit en fin de journee ; present dans les heures reelles ET prevues (38 cas sur 6 ans).
# --------------------------------------------------------------------------------------
SILVER_FIELDS: list[FieldSpec] = [
    # --- identifiant ---
    FieldSpec("flight_id", None, "string", True, True,
              "Identifiant du vol : SHA-256 de date + compagnie + numero + origine + destination + heure prevue"),
    # --- date ---
    FieldSpec("flight_date", "FlightDate", "date", True, True, "Date du vol (heure locale de l'aeroport de depart)"),
    FieldSpec("year", "Year", "int", True, True, "Annee"),
    FieldSpec("quarter", "Quarter", "int", True, True, "Trimestre 1-4"),
    FieldSpec("month", "Month", "int", True, True, "Mois 1-12"),
    FieldSpec("day_of_month", "DayofMonth", "int", True, True, "Jour du mois 1-31"),
    FieldSpec("day_of_week", "DayOfWeek", "int", True, True, "Jour de la semaine 1 (lundi) - 7 (dimanche)"),
    # --- compagnie et vol ---
    FieldSpec("carrier_code", "Reporting_Airline", "string", True, True, "Code de la compagnie (ex. AA, DL, 9E)"),
    FieldSpec("carrier_dot_id", "DOT_ID_Reporting_Airline", "int", True, True, "Identifiant DOT de la compagnie"),
    FieldSpec("flight_number", "Flight_Number_Reporting_Airline", "int", True, True, "Numero de vol"),
    FieldSpec("tail_number_hash", "Tail_Number", "string", False, True,
              "Immatriculation pseudonymisee (SHA-256 avec cle secrete PSEUDO_KEY) - fiche section 5 ; vide pour 0,97 % des vols"),
    # --- aeroports ---
    FieldSpec("origin", "Origin", "string", True, True, "Code IATA de l'aeroport de depart"),
    FieldSpec("origin_airport_id", "OriginAirportID", "int", True, True, "Identifiant BTS de l'aeroport de depart"),
    FieldSpec("origin_city", "OriginCityName", "string", True, True, "Ville de depart (ex. 'New York, NY')"),
    FieldSpec("origin_state", "OriginState", "string", True, True, "Etat de depart"),
    FieldSpec("dest", "Dest", "string", True, True, "Code IATA de l'aeroport d'arrivee"),
    FieldSpec("dest_airport_id", "DestAirportID", "int", True, True, "Identifiant BTS de l'aeroport d'arrivee"),
    FieldSpec("dest_city", "DestCityName", "string", True, True, "Ville d'arrivee"),
    FieldSpec("dest_state", "DestState", "string", True, True, "Etat d'arrivee"),
    # --- programme (connu avant le vol) ---
    FieldSpec("crs_dep_time", "CRSDepTime", "string", True, True, "Depart prevu hhmm, heure locale"),
    FieldSpec("crs_arr_time", "CRSArrTime", "string", True, True, "Arrivee prevue hhmm, heure locale"),
    FieldSpec("dep_time_block", "DepTimeBlk", "string", True, True, "Tranche horaire de depart prevue (ex. 0800-0859)"),
    FieldSpec("arr_time_block", "ArrTimeBlk", "string", True, True, "Tranche horaire d'arrivee prevue"),
    FieldSpec("crs_elapsed_time_min", "CRSElapsedTime", "double", False, True,
              "Duree prevue (minutes) ; vide pour quelques vols annules (14 cas sur 6 ans)"),
    FieldSpec("distance_miles", "Distance", "double", True, True, "Distance (miles)"),
    FieldSpec("distance_group", "DistanceGroup", "int", True, True, "Groupe de distance BTS (tranches de 250 miles)"),
    # --- realise au depart (connu APRES le depart) ---
    FieldSpec("dep_time", "DepTime", "string", False, False, "Depart reel hhmm (vide si annule avant depart)"),
    FieldSpec("dep_delay_min", "DepDelay", "double", False, False, "Retard au depart (minutes, negatif = en avance)"),
    FieldSpec("dep_delay_min_pos", "DepDelayMinutes", "double", False, False, "Retard au depart, negatifs ramenes a 0"),
    FieldSpec("dep_del15", "DepDel15", "int", False, False, "1 si retard au depart >= 15 min"),
    FieldSpec("taxi_out_min", "TaxiOut", "double", False, False, "Roulage au depart (minutes)"),
    FieldSpec("wheels_off", "WheelsOff", "string", False, False, "Decollage hhmm"),
    # --- realise a l'arrivee ---
    FieldSpec("wheels_on", "WheelsOn", "string", False, False, "Atterrissage hhmm"),
    FieldSpec("taxi_in_min", "TaxiIn", "double", False, False, "Roulage a l'arrivee (minutes)"),
    FieldSpec("arr_time", "ArrTime", "string", False, False, "Arrivee reelle hhmm"),
    FieldSpec("arr_delay_min", "ArrDelay", "double", False, False,
              "Retard a l'arrivee (minutes) ; vide <=> vol annule ou deroute"),
    FieldSpec("arr_delay_min_pos", "ArrDelayMinutes", "double", False, False, "Retard a l'arrivee, negatifs ramenes a 0"),
    FieldSpec("arr_del15", "ArrDel15", "int", False, False,
              "1 si retard a l'arrivee >= 15 min - CIBLE ML proposee (fiche : retard >= 15 min)"),
    FieldSpec("actual_elapsed_time_min", "ActualElapsedTime", "double", False, False, "Duree reelle (minutes)"),
    FieldSpec("air_time_min", "AirTime", "double", False, False, "Temps en vol (minutes)"),
    # --- statut ---
    FieldSpec("cancelled", "Cancelled", "int", True, False, "1 si vol annule"),
    FieldSpec("cancellation_code", "CancellationCode", "string", False, False,
              "Cause d'annulation : A compagnie, B meteo, C NAS, D securite"),
    FieldSpec("diverted", "Diverted", "int", True, False, "1 si vol deroute"),
    # --- causes du retard (remplies seulement si arr_del15 = 1) ---
    FieldSpec("carrier_delay_min", "CarrierDelay", "double", False, False, "Retard du a la compagnie"),
    FieldSpec("weather_delay_min", "WeatherDelay", "double", False, False, "Retard du a la meteo"),
    FieldSpec("nas_delay_min", "NASDelay", "double", False, False, "Retard du au systeme aerien national"),
    FieldSpec("security_delay_min", "SecurityDelay", "double", False, False, "Retard du a la securite"),
    FieldSpec("late_aircraft_delay_min", "LateAircraftDelay", "double", False, False, "Retard du a l'avion precedent"),
    # --- tracabilite (copiees du Bronze) ---
    FieldSpec("_source", "_source", "string", True, None, "Source des donnees ('bts') [FICHE]"),
    FieldSpec("_source_file", "_source_file", "string", True, None, "Zip d'origine dans la landing"),
    FieldSpec("_ingestion_ts", "_ingestion_ts", "timestamp", True, None, "Horodatage d'ingestion Bronze [FICHE]"),
    FieldSpec("_silver_ts", None, "timestamp", True, None, "Horodatage de traitement Silver"),
]

FIELDS_BY_NAME = {f.name: f for f in SILVER_FIELDS}
SOURCE_TO_SILVER = {f.source: f.name for f in SILVER_FIELDS if f.source and f.name != "tail_number_hash"}
REQUIRED_FIELDS = [f.name for f in SILVER_FIELDS if f.required]
FEATURE_CANDIDATES = [f.name for f in SILVER_FIELDS if f.known_before_departure is True and f.name != "flight_id"]
POST_DEPARTURE_FIELDS = [f.name for f in SILVER_FIELDS if f.known_before_departure is False]
TARGET = "arr_del15"

# --------------------------------------------------------------------------------------
# 2. flight_id
#    Cle verifiee sur les 72 fichiers : 0 doublon sur ces 6 colonnes (inventaire, etape 1).
#    Format exact des composants (indispensable pour obtenir le meme id en batch et en streaming) :
#      flight_date  'AAAA-MM-JJ'
#      carrier_code  majuscules, sans espaces
#      flight_number entier sans zeros initiaux ('100', pas '0100')
#      origin, dest  majuscules
#      crs_dep_time  4 caracteres hhmm ('0856')
# --------------------------------------------------------------------------------------
FLIGHT_ID_COMPONENTS = ["flight_date", "carrier_code", "flight_number", "origin", "dest", "crs_dep_time"]


def flight_id_py(flight_date: str, carrier_code: str, flight_number: int | str,
                 origin: str, dest: str, crs_dep_time: str) -> str:
    """Version Python pure (producteurs Kafka, tests)."""
    key = "|".join([
        str(flight_date),
        str(carrier_code).strip().upper(),
        str(int(flight_number)),
        str(origin).strip().upper(),
        str(dest).strip().upper(),
        str(crs_dep_time).strip().zfill(4),
    ])
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def flight_id_col():
    """Version Spark : a appliquer sur des colonnes deja au format Silver."""
    from pyspark.sql import functions as F
    return F.sha2(F.concat_ws(
        "|",
        F.date_format("flight_date", "yyyy-MM-dd"),
        F.upper(F.trim("carrier_code")),
        F.col("flight_number").cast("int").cast("string"),
        F.upper(F.trim("origin")),
        F.upper(F.trim("dest")),
        F.lpad(F.trim("crs_dep_time"), 4, "0"),
    ), 256)


def silver_struct():
    """StructType Spark de la table Silver (ordre de SILVER_FIELDS)."""
    from pyspark.sql import types as T
    mapping = {"string": T.StringType(), "int": T.IntegerType(), "double": T.DoubleType(),
               "date": T.DateType(), "timestamp": T.TimestampType()}
    return T.StructType([T.StructField(f.name, mapping[f.dtype], not f.required) for f in SILVER_FIELDS])


# --------------------------------------------------------------------------------------
# 3. Regles de validation
#    severity = "reject" : la ligne part en QUARANTAINE avec la raison
#    severity = "warn"   : la ligne reste en Silver, l'anomalie est comptee dans le rapport
#    Les bornes "warn" sont volontairement larges : les retards extremes sont reels (etape 1.4).
# --------------------------------------------------------------------------------------
HHMM_REGEX = r"^(([01][0-9]|2[0-3])[0-5][0-9]|2400)$"   # 0000-2359 + 2400 (minuit, fin de journee)
CRS_HHMM_REGEX = HHMM_REGEX   # v0.2 : 2400 existe aussi dans les heures prevues (test 6 ans)

VALIDATION_RULES: list[dict] = [
    {"id": "R00", "severity": "reject", "rule": "castable", "columns": ["*"],
     "why": "valeur non convertible dans le type Silver (ex. '1.50' pour un indicateur, date illisible)"},
    {"id": "R01", "severity": "reject", "rule": "not_null", "columns": REQUIRED_FIELDS,
     "why": "champ obligatoire vide"},
    {"id": "R02", "severity": "reject", "rule": "unique", "columns": ["flight_id"],
     "why": "doublon du vol (on garde une seule ligne)"},
    {"id": "R03", "severity": "reject", "rule": "between", "column": "flight_date",
     "min": "2020-01-01", "max": "2025-12-31", "why": "date hors periode du projet"},
    {"id": "R04", "severity": "reject", "rule": "consistent_date", "columns": ["flight_date", "year", "month", "day_of_month"],
     "why": "Year/Month/DayofMonth differents de FlightDate"},
    {"id": "R05", "severity": "reject", "rule": "regex", "column": "crs_dep_time", "pattern": CRS_HHMM_REGEX,
     "why": "heure de depart prevue invalide"},
    {"id": "R06", "severity": "reject", "rule": "regex", "column": "crs_arr_time", "pattern": CRS_HHMM_REGEX,
     "why": "heure d'arrivee prevue invalide"},
    {"id": "R07", "severity": "reject", "rule": "regex", "columns": ["origin", "dest"], "pattern": r"^[A-Z0-9]{3}$",
     "why": "code aeroport invalide"},
    {"id": "R08", "severity": "reject", "rule": "in_set", "columns": ["cancelled", "diverted"], "values": [0, 1],
     "why": "indicateur different de 0/1"},
    {"id": "R09", "severity": "reject", "rule": "not_both", "columns": ["cancelled", "diverted"],
     "why": "vol a la fois annule et deroute"},
    {"id": "R10", "severity": "warn", "rule": "regex", "columns": ["dep_time", "wheels_off", "wheels_on", "arr_time"],
     "pattern": HHMM_REGEX, "why": "heure reelle invalide"},
    {"id": "R11", "severity": "warn", "rule": "in_set", "column": "cancellation_code", "values": ["A", "B", "C", "D"],
     "why": "code d'annulation inconnu"},
    {"id": "R12", "severity": "warn", "rule": "arr_delay_explained",
     "why": "arr_delay vide sur un vol ni annule ni deroute (0 cas en jan. 2024)"},
    {"id": "R13", "severity": "warn", "rule": "target_consistent",
     "why": "arr_del15 different de (arr_delay_min >= 15) (0 cas en jan. 2024)"},
    {"id": "R14", "severity": "warn", "rule": "between", "column": "distance_miles", "min": 1, "max": 6000,
     "why": "distance hors plage plausible"},
    {"id": "R15", "severity": "warn", "rule": "between", "column": "arr_delay_min", "min": -180, "max": 4000,
     "why": "retard hors plage habituelle ; des retards reels de plusieurs jours existent (4405 min = 3 j + 85 min)"},
]


def to_markdown() -> str:
    lines = [f"# Schema Silver des vols - version {SCHEMA_VERSION}", "",
             "Proposition du Membre 1 (Samia), a completer/valider par Hajar et Wissal.",
             "Source : `src/common/flight_schema.py`.", "",
             "| Colonne Silver | Colonne BTS | Type | Obligatoire | Connue avant depart | Description |",
             "|---|---|---|---|---|---|"]
    for f in SILVER_FIELDS:
        kb = {True: "oui", False: "**non**", None: "-"}[f.known_before_departure]
        lines.append(f"| `{f.name}` | {('`' + f.source + '`') if f.source else '*derivee*'} | {f.dtype} | "
                     f"{'oui' if f.required else 'non'} | {kb} | {f.description} |")
    lines += ["", "## flight_id", "", "SHA-256 (hexadecimal) de la chaine :", "",
              "`flight_date|carrier_code|flight_number|origin|dest|crs_dep_time`", "",
              "Exemple : `2024-01-08|9E|4801|LGA|OMA|0856`", "",
              "## Regles de validation", "", "| Id | Gravite | Regle | Raison |", "|---|---|---|---|"]
    for r in VALIDATION_RULES:
        target = r.get("column") or ", ".join(r.get("columns", [])) or "-"
        lines.append(f"| {r['id']} | {r['severity']} | {r['rule']} ({target}) | {r['why']} |")
    lines += ["", f"Cible ML proposee : `{TARGET}`.",
              f"Colonnes connues APRES le depart (a exclure des features) : {len(POST_DEPARTURE_FIELDS)}."]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    print(to_markdown(), end="")
