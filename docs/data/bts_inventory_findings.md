# Données BTS 2020–2025 — Constats de l'inventaire

Auteur : Samia Jrida (Membre 1 — Data Engineering Batch)
Sources : `docs/data/inventory/*` (script `src/batch/ingestion/inventory_bts.py`) et `notebooks/01_exploration_bts.ipynb`

## 1. Source

- Jeu de données : BTS TranStats, *Reporting Carrier On-Time Performance (1987–present)*
- Fichiers : `https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{AAAA}_{M}.zip`
- Chaque zip contient 1 CSV et 1 `readme.html`
- Empreinte SHA-256 de chaque zip : `data/raw/bts/zip/_download_manifest.csv` et `docs/data/inventory/bts_files_inventory.csv`

## 2. Volume

| Indicateur | Valeur |
|---|---|
| Fichiers mensuels | 72 (2020-01 → 2025-12), 0 erreur |
| Lignes (vols) | 38 341 455 |
| Volume zip | 1,92 Go |
| Volume CSV décompressé | 17,30 Go |

| Année | Vols | Annulés | Taux d'annulation | Déroutés | Taux de déroutement |
|---|---|---|---|---|---|
| 2020 | 4 688 354 | 281 034 | 5,99 % | 7 744 | 0,17 % |
| 2021 | 5 995 397 | 103 060 | 1,72 % | 14 117 | 0,24 % |
| 2022 | 6 729 125 | 181 286 | 2,69 % | 15 826 | 0,24 % |
| 2023 | 6 847 899 | 87 943 | 1,28 % | 16 552 | 0,24 % |
| 2024 | 7 079 061 | 96 315 | 1,36 % | 17 499 | 0,25 % |
| 2025 | 7 001 619 | 102 876 | 1,47 % | 19 258 | 0,28 % |

2020 est atypique (COVID : volume réduit, annulations ×4). Découpage ML prévu par la fiche :
entraînement 2022–2024 = 20 656 085 vols, test 2025 = 7 001 619 vols ; 2020–2021 (10 683 751 vols) servent à l'analyse historique.

## 3. Schéma

- **Un seul schéma sur les 72 fichiers** : 110 colonnes, mêmes noms, même ordre (signature `f53904b2b8`).
- La 110ᵉ colonne est vide et sans nom (virgule en fin de ligne) → à supprimer à l'ingestion Bronze.
- Les noms réels sont en CamelCase (`ArrDelay`, `Reporting_Airline`, `DayofMonth`…). Ils seront renommés en snake_case en Silver via `src/common/flight_schema.py`.
- Aucune ligne mal formée, aucun problème d'encodage, aucune ligne dont Year/Month diffère du nom du fichier.

## 4. Clé du vol (candidate pour `flight_id`)

`FlightDate + Reporting_Airline + Flight_Number_Reporting_Airline + Origin + Dest + CRSDepTime`

- 0 doublon dans chacun des 72 fichiers.
- `FlightDate` est cohérent avec le fichier, donc la clé est aussi unique sur l'ensemble des 38,3 M de lignes.
- Statut : proposition, à valider avec Hajar et Wissal.

## 5. Constats de l'exploration (janvier 2024, 547 271 vols)

| Constat | Conséquence pour le pipeline |
|---|---|
| `ArrDelay` vide ⇔ vol annulé ou dérouté (21 901 = 20 389 + 1 512) | Vides normaux : ni remplacement par 0, ni quarantaine |
| 605 vols annulés ont une heure de départ réelle | Annulés après départ de la porte ; conserver |
| Causes de retard renseignées ⇔ `ArrDel15 = 1` ; somme des causes = `ArrDelay` | Vides normaux ; colonnes **connues après le vol** |
| `ArrDel15` = (`ArrDelay` ≥ 15) sur 100 % des lignes | Cible ML fiable |
| Heures `hhmm` sur 4 caractères ; `2400` (minuit, fin de journée) présent sur les heures réelles, et aussi sur 38 heures prévues sur 6 ans (corrigé en 5.2 : en janvier 2024 seules les heures réelles en contenaient) | Lire en texte ; `2400` est valide ; = 00:00 le lendemain |
| Arrivée parfois « avant » le départ (vols de nuit) | Ajouter un jour lors de la construction des dates-heures |
| Retards extrêmes réels (ArrDelay max 3 136 min, TaxiIn max 444 min) | Ne pas supprimer ; bornes larges dans Great Expectations |
| Taux de retard ≥ 15 min : 24,06 % ; moyenne +10,4 min, médiane −5 min | Dashboards : privilégier taux et médiane |
| `Tail_Number` vide à 0,97 % | Champ facultatif ; à pseudonymiser (fiche, §5) |

## 6. Colonnes connues après le vol (à exclure des features ML)

`DepTime`, `DepDelay`, `DepDelayMinutes`, `DepDel15`, `DepartureDelayGroups`, `TaxiOut`, `WheelsOff`, `WheelsOn`, `TaxiIn`,
`ArrTime`, `ArrDelay`, `ArrDelayMinutes`, `ArrDel15` (cible), `ArrivalDelayGroups`, `ActualElapsedTime`, `AirTime`,
`Cancelled`, `CancellationCode`, `Diverted`, `CarrierDelay`, `WeatherDelay`, `NASDelay`, `SecurityDelay`, `LateAircraftDelay`,
`FirstDepTime`, `TotalAddGTime`, `LongestAddGTime`, toutes les colonnes `Div*`.

## 7. Points restant à décider en équipe

1. Noms canoniques et types (schéma commun, M1 + M2 + M3).
2. Définition finale de `flight_id`.
3. Traitement des vols annulés et déroutés dans la table ML (exclus de l'entraînement ou non).

## 8. Contrôle qualité sur les 6 ans (étape 5.2)

Module de nettoyage appliqué aux 38 341 455 lignes du Bronze (sans écriture), après correction des règles :

| Cas | Lignes | Traitement |
|---|---|---|
| Heures prévues `2400` (CRSDepTime 2, CRSArrTime 36) | 38 | Valides → Silver |
| Vols annulés sans durée prévue (`CRSElapsedTime` vide) | 14 | Valides → Silver (champ facultatif) |
| Vol sans numéro (F9 MIA→ATL, 2024-08-25) : `flight_id` incalculable | 1 | Quarantaine |
| `ArrDelay` vide sur un vol ni annulé ni dérouté (trou BTS) | 5 | Silver + avertissement R12 ; cible `arr_del15` vide |
| Retards de plusieurs jours (4 405 et 4 336 min = 3 jours + 85 / 16 min) | 2 | Silver + avertissement R15 (valeurs réelles) |
