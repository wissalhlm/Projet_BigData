# Catalogue des données — chemin Batch (Membre 1)

Auteur : Samia Jrida (Membre 1 — Data Engineering Batch) · Fiche : « Documentation des données et catalogue »
Mise à jour : décembre 2026 · Schéma Silver : `0.2.0-proposition-M1`

Ce catalogue décrit **toutes les tables produites par le chemin batch**, de la source BTS jusqu'au dashboard :
où elles sont, ce qu'elles contiennent, qui les produit, qui les utilise et comment leur qualité est contrôlée.

## 1. Lignage (d'où viennent les données)

```mermaid
flowchart LR
    BTS["BTS TranStats<br/>72 zips mensuels<br/>2020-2025"] -->|download_bts.ps1| LOCAL["PC : data/raw/bts/zip<br/>(supprimable après dépôt)"]
    LOCAL -->|upload_bts_landing.py| LAND["MinIO landing<br/>bts/year=/month=/*.zip"]
    LAND -->|stage_bts_csv.py| STG["MinIO staging<br/>*.csv.gz (temporaire)"]
    STG -->|bronze_bts.py| BRZ["Bronze Delta<br/>bts_flights"]
    BRZ -->|silver_bts.py + cleaning.py| SLV["Silver Delta<br/>bts_flights"]
    BRZ -->|silver_bts.py| QUA["Silver Delta<br/>bts_flights_quarantine"]
    SLV -->|validate_silver.py| GX["Rapport Great Expectations"]
    SLV -->|gold_cube.py Spark SQL| GLD["Gold Delta<br/>5 tables du cube"]
    GLD -->|export_gold_postgres.py| PG["PostgreSQL<br/>public.gold_*"]
    PG --> SUP["Superset<br/>Performance des vols"]
```

Enchaînement en une commande : `python -m src.batch.run_batch --years AAAA [--months M ...]`
(étapes `stage → bronze → silver → quality → gold → export`).

## 2. Vue d'ensemble des tables

| Couche | Table / emplacement | Format | Partition | Lignes | Taille | Producteur |
|---|---|---|---|---|---|---|
| Source | `transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_AAAA_M.zip` | ZIP (CSV) | mois | 38 341 455 | 1,92 Go (17,3 Go décompressé) | BTS |
| Landing | `s3://flightdelay-landing/bts/year=AAAA/month=MM/*.zip` | ZIP original | année / mois | 72 fichiers | 1,92 Go | `upload_bts_landing.py` |
| Staging | `s3a://flightdelay-lake/staging/bts_csv/year=AAAA/month=MM/*.csv.gz` | CSV gzip | année / mois | — | 2,0 Go | `stage_bts_csv.py` (supprimé après Silver, recréable) |
| Bronze | `s3a://flightdelay-lake/bronze/bts_flights` | Delta | `_year`, `_month` | **38 341 455** | 1,55 Go | `bronze_bts.py` |
| Silver | `s3a://flightdelay-lake/silver/bts_flights` | Delta | `year`, `month` | **38 341 454** | — | `silver_bts.py` |
| Silver | `s3a://flightdelay-lake/silver/bts_flights_quarantine` | Delta | `_year`, `_month` | **1** | — | `silver_bts.py` |
| Gold | `s3a://flightdelay-lake/gold/flight_performance_cube` | Delta | — | 676 458 | — | `gold_cube.py` |
| Gold | `s3a://flightdelay-lake/gold/performance_company` | Delta | — | 1 137 | — | `gold_cube.py` |
| Gold | `s3a://flightdelay-lake/gold/performance_airport` | Delta | — | 50 061 | — | `gold_cube.py` |
| Gold | `s3a://flightdelay-lake/gold/performance_route` | Delta | — | 404 210 | — | `gold_cube.py` |
| Gold | `s3a://flightdelay-lake/gold/performance_period` | Delta | — | 9 576 | — | `gold_cube.py` |
| Gold | `s3a://flightdelay-lake/gold/ml_features` | Delta | `year` | ≈ 27,7 M | — | `src/ml/features/build_features.py` (M3) |
| Gold | `s3a://flightdelay-lake/gold/predictions` | Delta | `year` | ≈ 7 M (2025) | — | `src/ml/prediction/predict.py` (M3) |
| Restitution | PostgreSQL `flightdelay.public.gold_<table>` (×5) + `gold_predictions` | Tables SQL | — | = Gold | 175 Mo + 132 Mo + 16 Mo + 3 Mo + 0,4 Mo | `export_gold_postgres.py`, `predict.py` (M3) |

Responsable des 5 tables du cube et de leur export : **Membre 1 (Samia)**.
`gold/ml_features` et `gold/predictions` : **Membre 3 (Wissal)** — détail dans
`docs/handover/transmission_M3_ml.md`. Le streaming (M2) écrit ses propres tables ;
Silver et Gold batch sont en **lecture seule** pour M2 et M3.

## 3. Fiches des tables

### 3.1 Landing — fichiers BTS originaux
- **Contenu** : les 72 zips mensuels **tels quels** (fiche, point « Collecte »), 1 CSV + 1 `readme.html` chacun.
- **Traçabilité** : empreinte SHA-256 dans les métadonnées de chaque objet ; manifestes de dépôt dans `bts/_manifests/`.
- **Règle** : immuable (un fichier différent n'écrase jamais l'existant : statut `CONFLICT`).

### 3.2 Bronze — `bronze/bts_flights`
- **Grain** : 1 ligne = 1 ligne du CSV BTS (1 vol programmé).
- **Colonnes** : les **109 colonnes BTS d'origine, en texte**, noms d'origine (liste : `docs/data/inventory/bts_columns_inventory.csv`),
  sans la 110ᵉ colonne vide ; + `_year`, `_month` (partition), `_ingestion_ts`, `_source` (fiche), `_source_file`, `_source_sha256`.
- **Rechargement** : par mois (`replaceWhere`), sans doublon.
- **Contrôle** : lignes par mois = lignes comptées en staging = inventaire.

### 3.3 Silver — `silver/bts_flights`
- **Grain** : 1 ligne = 1 vol, identifié par `flight_id` (unique).
- **Dictionnaire des colonnes** : `docs/data/silver_schema.md` (52 colonnes : nom, colonne BTS source, type, obligatoire,
  connue avant le départ, description). Généré depuis `src/common/flight_schema.py`.
- **Transformations** (`src/common/cleaning.py`) : renommage snake_case, typage, pseudonymisation de l'immatriculation
  (`tail_number_hash`), calcul de `flight_id`, 15 règles de validation, dédoublonnage, séparation Silver / quarantaine.
- **Valeurs vides normales** : `arr_delay_min` / `arr_del15` vides pour les vols annulés ou déroutés ; causes de retard
  vides si `arr_del15 = 0` ; `crs_elapsed_time_min` vide pour 14 vols annulés.

### 3.4 Quarantaine — `silver/bts_flights_quarantine`
- **Contenu** : lignes rejetées, avec `_reject_reasons` (ex. `R01:flight_number`), `_warn_reasons` et `_raw`
  (valeurs BTS d'origine).
- **Contenu actuel** : 1 ligne (F9 MIA→ATL du 25/08/2024, sans numéro de vol : `flight_id` incalculable).

### 3.5 Gold — cube analytique (Spark SQL)
Axes de la fiche : compagnie, aéroport, trajet, période.

| Table | Grain (1 ligne =) | Usage |
|---|---|---|
| `flight_performance_cube` | année × mois × compagnie × origine × destination | Table de base **additive** : tous les filtres du dashboard |
| `performance_company` | année × mois × compagnie | Taux, médiane et P90 par compagnie |
| `performance_airport` | année × mois × aéroport × rôle (`depart` / `arrivee`) | Performance par aéroport |
| `performance_route` | année × mois × origine × destination | Performance par trajet |
| `performance_period` | année × mois × jour de semaine × tranche horaire | Analyse par jour et heure |

**Mesures additives** (toutes les tables Gold) :

| Colonne | Définition |
|---|---|
| `flights` | Nombre de vols programmés |
| `cancelled_flights` / `diverted_flights` | Vols annulés / déroutés |
| `arrived_flights` | Vols ni annulés ni déroutés |
| `flights_with_arr_status` | Vols dont `arr_del15` est connu (dénominateur du taux de retard) |
| `delayed15_flights` | Vols avec retard à l'arrivée ≥ 15 min (fiche) |
| `flights_with_dep_status`, `dep_delayed15_flights` | Idem au départ |
| `sum_arr_delay_min`, `n_arr_delay` | Somme et nombre de retards à l'arrivée (moyenne = somme / nombre) |
| `sum_dep_delay_min`, `n_dep_delay` | Idem au départ |
| `carrier_delay_min`, `weather_delay_min`, `nas_delay_min`, `security_delay_min`, `late_aircraft_delay_min` | Minutes de retard par cause |
| `cancelled_carrier`, `cancelled_weather`, `cancelled_nas`, `cancelled_security` | Annulations par code A / B / C / D |
| `sum_distance_miles` | Somme des distances |

**Indicateurs** (tables par axe, non additifs) : `delay_rate` = `delayed15_flights / flights_with_arr_status` ;
`dep_delay_rate` ; `cancellation_rate` = `cancelled_flights / flights` ; `diversion_rate` ; `avg_arr_delay_min` ;
`avg_dep_delay_min` ; `median_arr_delay_min` et `p90_arr_delay_min` (percentile approché) ; `avg_distance_miles`.
Colonne technique : `_gold_ts` (date de calcul).

> Règle d'usage : ne jamais faire la moyenne des taux ; toujours recalculer **somme / somme** à partir des mesures additives.

### 3.6 PostgreSQL et Superset
- Base `flightdelay`, schéma `public` : `gold_flight_performance_cube`, `gold_performance_company`,
  `gold_performance_airport`, `gold_performance_route`, `gold_performance_period` (copies exactes du Gold).
- Superset : jeux de données sur ces 5 tables ; indicateurs enregistrés (`taux_retard`, `taux_annulation`,
  `retard_moyen_min`, …) ; colonne calculée `periode = MAKE_DATE(year, month, 1)`.
- Dashboard **« Performance des vols »** : 4 KPI + 6 graphiques, filtres année / mois / compagnie / aéroports.
  Export : `dashboards/superset/performance_des_vols.zip` ; aperçu : `docs/dashboard/`.

## 4. Qualité

| Contrôle | Où | Résultat (décembre 2026) |
|---|---|---|
| Inventaire des 72 fichiers (schéma, lignes, encodage) | `docs/data/inventory/` | 1 seul schéma, 0 ligne mal formée |
| Empreintes SHA-256 landing / staging | scripts 3 et 4.2 | 72 / 72 vérifiées |
| Lignes Bronze = inventaire | `bronze_bts.py` + tests | 38 341 455 = 38 341 455 |
| Règles R00–R15 (rejet / avertissement) | `cleaning.py` | 1 rejet, 7 avertissements expliqués |
| Great Expectations (suite critique, 49 attentes) | `docs/quality/gx_silver_report.md` | 49/49 sur chaque année |
| Indicateurs Gold = Pandas / inventaire | `scripts/checks/check_gold_indicators.py` | 16/16 |
| Tests unitaires / de bout en bout | `tests/` | 43 + 14 réussis |

## 5. Reproduire la chaîne

```powershell
function dcb { docker compose -f infrastructure/docker/batch-dev/docker-compose.yml --env-file infrastructure/docker/batch-dev/.env @args }
.\scripts\bts\download_bts.ps1                                         # 1. télécharger
dcb exec spark-batch python src/batch/ingestion/upload_bts_landing.py   # 2. landing
dcb exec spark-batch python -m src.batch.run_batch --years 2020 2021 2022 2023 2024 2025   # 3. stage -> export
dcb exec spark-batch python -m pytest -m integration -q                 # 4. vérifier
```

Documents liés : `docs/data/bts_inventory_findings.md` (constats), `docs/data/silver_schema.md` (dictionnaire Silver),
`docs/architecture/batch_stack_versions.md` (versions), `docs/handover/transmission_M1_silver.md` (interfaces M2 / M3).
