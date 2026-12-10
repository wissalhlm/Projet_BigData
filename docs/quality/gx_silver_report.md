# Rapport qualite Great Expectations - table Silver des vols

- Execution : 2026-12-10 00:07 UTC | Great Expectations 1.25.0 | schema 0.2.0-proposition-M1
- Table : `s3a://flightdelay-lake/silver/bts_flights`

| Annee | Bronze | Quarantaine | Critique | Surveillance | Attentes critiques OK | Attentes surveillance OK |
|---|---|---|---|---|---|---|
| 2020 | 4,688,354 | 0 | REUSSI | A EXAMINER | 49/49 | 7/8 |
| 2021 | 5,995,397 | 0 | REUSSI | REUSSI | 49/49 | 8/8 |
| 2022 | 6,729,125 | 0 | REUSSI | REUSSI | 49/49 | 8/8 |
| 2023 | 6,847,899 | 0 | REUSSI | A EXAMINER | 49/49 | 6/8 |
| 2024 | 7,079,061 | 1 | REUSSI | A EXAMINER | 49/49 | 7/8 |

## Attentes non satisfaites

- 2020 [surveillance] `expect_column_values_to_not_be_null` (arr_del15) : 288779 valeur(s) inattendue(s), exemples ['None', 'None', 'None', 'None', 'None']
- 2023 [surveillance] `expect_column_values_to_be_between` (arr_delay_min) : 1 valeur(s) inattendue(s), exemples ['4405.0']
- 2023 [surveillance] `expect_column_values_to_be_between` (dep_delay_min) : 1 valeur(s) inattendue(s), exemples ['4413.0']
- 2024 [surveillance] `expect_column_values_to_be_between` (taxi_in_min) : 2 valeur(s) inattendue(s), exemples ['444.0', '355.0']

Suite critique : contrat de la table (colonnes, nombre de lignes = Bronze - quarantaine, flight_id unique, champs obligatoires, formats).
Suite surveillance : valeurs inhabituelles mais reelles (voir docs/data/bts_inventory_findings.md, section 8).
