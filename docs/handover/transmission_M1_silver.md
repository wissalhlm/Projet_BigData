# Transmission Membre 1 → Membres 2 et 3 : couche Silver des vols BTS

Auteur : Samia Jrida (Membre 1 — Data Engineering Batch) · Branche : `develop/samia`
Statut : **[TÂCHE COMMUNE — PART M1] terminée**. Ce document liste ce qui est prêt et ce qui reste à
compléter par Hajar (M2) et Wissal (M3), conformément à la fiche (section 6, tâches communes).

## 1. Ce qui est prêt

| Élément | Emplacement | Contenu |
|---|---|---|
| Landing (fichiers BTS originaux) | `s3://flightdelay-landing/bts/year=AAAA/month=MM/*.zip` | 72 zips 2020–2025, SHA-256 vérifiés |
| Bronze | `s3a://flightdelay-lake/bronze/bts_flights` (Delta, partitions `_year`, `_month`) | 38 341 455 lignes, 109 colonnes BTS en texte + `_ingestion_ts`, `_source`, `_source_file`, `_source_sha256` |
| **Silver** | `s3a://flightdelay-lake/silver/bts_flights` (Delta, partitions `year`, `month`) | **38 341 454 lignes**, 52 colonnes, schéma `0.2.0-proposition-M1` |
| Quarantaine | `s3a://flightdelay-lake/silver/bts_flights_quarantine` (Delta, partitions `_year`, `_month`) | 1 ligne (vol sans numéro, 2024-08-25), raisons + valeurs BTS d'origine (`_raw`) |
| Schéma commun | `src/common/flight_schema.py`, `docs/data/silver_schema.md` | Noms, types, obligatoires, `flight_id`, règles de validation |
| Nettoyage partagé | `src/common/cleaning.py` | Fonctions PySpark sans lecture/écriture : utilisables en batch **et** en streaming |
| Qualité | `docs/quality/gx_silver_report.md` | Great Expectations : suite critique 49/49 sur les 6 années |
| Constats sur les données | `docs/data/bts_inventory_findings.md` | Volumes, anomalies réelles, décisions |

Versions communes proposées (`docs/architecture/batch_stack_versions.md`) : Spark 3.5.8, Delta 3.3.2,
Java 17, Python 3.11, hadoop-aws 3.3.4. **Les trois membres doivent utiliser les mêmes versions** pour lire
et écrire les mêmes tables Delta.

## 2. Règles d'usage (interface entre nos modules)

1. **Silver est en lecture seule** pour M2 et M3. Toute table dérivée s'écrit dans votre propre espace :
   Gold (`s3a://flightdelay-lake/gold/...`) ou vos tables streaming.
2. **Le schéma ne se modifie que dans `src/common/flight_schema.py`**, par Pull Request relue par les trois
   membres. La version (`SCHEMA_VERSION`) est inscrite dans l'historique Delta de chaque écriture Silver.
3. **`flight_id`** est la clé commune (fiche, point 6) :
   SHA-256 de `flight_date|carrier_code|flight_number|origin|dest|crs_dep_time`, avec le format exact décrit
   dans `flight_schema.py` (date `AAAA-MM-JJ`, numéro sans zéros initiaux, heure `hhmm` sur 4 caractères).
   Utiliser **uniquement** `flight_id_py()` (Python) ou `flight_id_col()` (Spark).
   Clé vérifiée : 0 doublon sur les 38,3 M de vols.
4. **Pseudonymisation** (fiche, section 5) : `tail_number_hash` = SHA-256 avec la clé secrète `PSEUDO_KEY`.
   La clé est transmise **hors de Git** (message privé). Le streaming doit utiliser **la même clé**.

## 3. Pour Hajar (M2) — streaming et réconciliation

**Fait par M1 :** module de nettoyage partagé, schéma, `flight_id`, Silver batch de référence.

**À faire par M2 (fiche) :**

1. **Rejeu BTS dans Kafka.** Pour que le nettoyage partagé s'applique tel quel, les messages doivent porter
   les **noms de colonnes BTS d'origine en texte** (comme le Bronze : `FlightDate`, `Reporting_Airline`,
   `CRSDepTime`…). Source possible : la table Bronze ou `s3a://flightdelay-lake/staging/bts_csv/`.
2. **Spark Structured Streaming** : appliquer les mêmes fonctions que le batch :
   ```python
   from src.common import cleaning as cl
   df = cl.to_silver_columns(stream_df, PSEUDO_KEY)   # renommage, types, flight_id, pseudonymisation
   df = cl.add_validation(df)                         # règles R00–R15
   # doublons : dropDuplicatesWithinWatermark(["flight_id"]) avec un watermark (add_duplicate_flag est batch)
   silver_df, quarantine_df = cl.split_silver_quarantine(df)
   ```
   **Attention :** `_source`, `_source_file` et `_ingestion_ts` sont **obligatoires** (règle R01). Le Bronze du
   flux doit donc les fournir, comme le demande la fiche (« horodatage d'ingestion et source ») : par exemple
   `_source = "bts_replay"`, `_source_file = "<topic>-<partition>-<offset>"`, `_ingestion_ts` = heure de réception.
   Sinon, toutes les lignes du flux partiraient en quarantaine.
3. **Réconciliation dans Gold** (fiche, point 6) : lignes du flux marquées `is_provisional`, puis
   remplacées par les valeurs consolidées de **Silver batch** via `MERGE` Delta sur `flight_id`.
   Le MERGE a été testé avec succès dans l'environnement batch (`scripts/checks/smoke_test_delta_minio.py`).
4. **Environnement commun** : l'environnement `infrastructure/docker/batch-dev/` ne sert qu'au
   développement du Membre 1. Points à reprendre dans le Docker Compose commun : image MinIO
   (l'image officielle n'est plus publiée, voir `batch_stack_versions.md`, section 3), versions Spark/Delta,
   variables `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `PSEUDO_KEY`.

## 4. Pour Wissal (M3) — cible et features

**Fait par M1 (part M1 de « Définition des features ») :** liste des colonnes disponibles, classées selon
qu'elles sont connues avant ou après le départ.

- **Cible proposée** (fiche : retard à l'arrivée ≥ 15 min) : `arr_del15` (0/1).
  Vérifié : `arr_del15` = (`arr_delay_min` ≥ 15) sur 100 % des lignes renseignées.
- **Features candidates : connues AVANT le départ** (25 colonnes) :
  `flight_date`, `year`, `quarter`, `month`, `day_of_month`, `day_of_week`, `carrier_code`, `carrier_dot_id`, `flight_number`, `tail_number_hash`, `origin`, `origin_airport_id`, `origin_city`, `origin_state`, `dest`, `dest_airport_id`, `dest_city`, `dest_state`, `crs_dep_time`, `crs_arr_time`, `dep_time_block`, `arr_time_block`, `crs_elapsed_time_min`, `distance_miles`, `distance_group`.
- **À exclure des features : connues APRÈS le départ** (22 colonnes, fiche : variables
  connues après le vol exclues) : `dep_time`, `dep_delay_min`, `dep_delay_min_pos`, `dep_del15`, `taxi_out_min`, `wheels_off`, `wheels_on`, `taxi_in_min`, `arr_time`, `arr_delay_min`, `arr_delay_min_pos`, `arr_del15`, `actual_elapsed_time_min`, `air_time_min`, `cancelled`, `cancellation_code`, `diverted`, `carrier_delay_min`, `weather_delay_min`, `nas_delay_min`, `security_delay_min`, `late_aircraft_delay_min`.
- **Lignes sans cible** : `arr_del15` est vide pour les vols annulés ou déroutés (normal), et pour
  5 vols arrivés sans retard enregistré (trous BTS, règle R12). À exclure de l'entraînement.
- **Valeurs extrêmes réelles** (conservées en Silver) : retards de plusieurs jours (jusqu'à 4 405 min),
  roulages jusqu'à 1 274 min. Les plafonner éventuellement dans les features.
- **Découpage temporel** (fiche) : entraînement **2022–2024**, test final **2025** ; filtrer sur la colonne
  `year`. Volumes Silver : 2022 = 6 729 125 ; 2023 = 6 847 899 ; 2024 = 7 079 060 ; 2025 = 7 001 619.
  2020 (COVID : −30 % de vols, 6 % d'annulations) et 2021 servent à l'analyse historique.
- **Heures** : `crs_dep_time` / `crs_arr_time` sont du texte `hhmm` ; `2400` = minuit en fin de journée.
  Les heures sont **locales à chaque aéroport** (BTS ne fournit pas de fuseau).

## 5. Décisions restant ouvertes

| Décision | Proposée par M1 | À valider par |
|---|---|---|
| Noms et types Silver (`0.2.0-proposition-M1`) | `flight_schema.py` | M2 + M3 |
| Définition de `flight_id` | 6 composants, SHA-256 | M2 + M3 |
| Cible `arr_del15` | Oui | M3 |
| Choix final des features parmi les candidates | Liste ci-dessus | M3 |
| Règles reject / warn (R00–R15) | `flight_schema.py` | M2 (streaming) |
| Versions Spark / Delta / Java / Python | `batch_stack_versions.md` | M2 + M3 |
| Image MinIO de l'environnement commun | Chainguard (dev M1) | M2 |

---

# Mise à jour — étapes 6 à 8 (Gold, restitution, tests)

## 6. Ce qui est prêt en plus

| Élément | Emplacement |
|---|---|
| Cube Gold (Spark SQL, 5 tables) | `s3a://flightdelay-lake/gold/*` — détails dans `docs/data/catalog.md` |
| Export PostgreSQL | base `flightdelay`, tables `public.gold_*` (`src/batch/gold/export_gold_postgres.py`) |
| Dashboard Superset « Performance des vols » | `dashboards/superset/performance_des_vols.zip` |
| Enchaînement du pipeline | `src/batch/run_batch.py` |
| Tests | `tests/unit` (43), `tests/integration` (14, bout en bout) |
| Catalogue des données | `docs/data/catalog.md` |

## 7. Pour Hajar (M2) — à reprendre dans l'environnement commun

⚠️ Écart temporaire à la fiche, accepté : faute d'environnement commun, PostgreSQL et Superset ont été ajoutés à
l'environnement de **développement** du Membre 1 (`infrastructure/docker/batch-dev/`). À intégrer dans le Docker
Compose commun :

| Service | Réglages utilisés |
|---|---|
| PostgreSQL | image `postgres:16.6` ; base `flightdelay` (tables Gold) + base `superset` (configuration Superset, créée par `postgres-init/01-create-superset-db.sql`) ; volume persistant |
| Superset | image construite depuis `apache/superset:6.1.0` + pilote `psycopg2-binary` (`superset/Dockerfile` : l'image 6.1.0 standard n'a pas de pilote) ; `superset/superset_config.py` ; variables `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` |
| Spark | pilote JDBC `postgresql-42.7.9.jar` intégré à l'image (le téléchargement au démarrage échouait dans le conteneur) ; variables `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD` |

**Réimporter le dashboard** : Superset → *Dashboards* → icône *Import* → `performance_des_vols.zip` → saisir le mot
de passe PostgreSQL. La connexion s'appelle `FlightDelay Gold` (hôte `postgres`, port interne `5432`).

Pour la réconciliation (fiche, point 6) : les tables Gold du cube sont **recalculées entièrement** à partir de
Silver batch ; les lignes provisoires du streaming doivent vivre dans des tables séparées, remplacées par MERGE sur
`flight_id`, sans modifier les tables du cube.

## 8. Pour Wissal (M3) — orchestration Airflow

Le DAG peut appeler **une seule commande** par période à traiter :

```bash
python -m src.batch.run_batch --years 2026 --months 1     # stage -> bronze -> silver -> quality -> gold -> export
```

- Code retour ≠ 0 si une étape échoue (le pipeline s'arrête à cette étape).
- `--steps` permet de ne lancer qu'une partie (ex. `--steps gold export`).
- Le téléchargement BTS (`scripts/bts/download_bts.ps1`) et le dépôt landing (`upload_bts_landing.py`) restent à
  placer en amont du DAG.
- Tests de non-régression à lancer après le pipeline : `python -m pytest -m integration -q`.
