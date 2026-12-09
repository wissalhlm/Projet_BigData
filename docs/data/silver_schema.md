# Schema Silver des vols - version 0.2.0-proposition-M1

Proposition du Membre 1 (Samia), a completer/valider par Hajar et Wissal.
Source : `src/common/flight_schema.py`.

| Colonne Silver | Colonne BTS | Type | Obligatoire | Connue avant depart | Description |
|---|---|---|---|---|---|
| `flight_id` | *derivee* | string | oui | oui | Identifiant du vol : SHA-256 de date + compagnie + numero + origine + destination + heure prevue |
| `flight_date` | `FlightDate` | date | oui | oui | Date du vol (heure locale de l'aeroport de depart) |
| `year` | `Year` | int | oui | oui | Annee |
| `quarter` | `Quarter` | int | oui | oui | Trimestre 1-4 |
| `month` | `Month` | int | oui | oui | Mois 1-12 |
| `day_of_month` | `DayofMonth` | int | oui | oui | Jour du mois 1-31 |
| `day_of_week` | `DayOfWeek` | int | oui | oui | Jour de la semaine 1 (lundi) - 7 (dimanche) |
| `carrier_code` | `Reporting_Airline` | string | oui | oui | Code de la compagnie (ex. AA, DL, 9E) |
| `carrier_dot_id` | `DOT_ID_Reporting_Airline` | int | oui | oui | Identifiant DOT de la compagnie |
| `flight_number` | `Flight_Number_Reporting_Airline` | int | oui | oui | Numero de vol |
| `tail_number_hash` | `Tail_Number` | string | non | oui | Immatriculation pseudonymisee (SHA-256 avec cle secrete PSEUDO_KEY) - fiche section 5 ; vide pour 0,97 % des vols |
| `origin` | `Origin` | string | oui | oui | Code IATA de l'aeroport de depart |
| `origin_airport_id` | `OriginAirportID` | int | oui | oui | Identifiant BTS de l'aeroport de depart |
| `origin_city` | `OriginCityName` | string | oui | oui | Ville de depart (ex. 'New York, NY') |
| `origin_state` | `OriginState` | string | oui | oui | Etat de depart |
| `dest` | `Dest` | string | oui | oui | Code IATA de l'aeroport d'arrivee |
| `dest_airport_id` | `DestAirportID` | int | oui | oui | Identifiant BTS de l'aeroport d'arrivee |
| `dest_city` | `DestCityName` | string | oui | oui | Ville d'arrivee |
| `dest_state` | `DestState` | string | oui | oui | Etat d'arrivee |
| `crs_dep_time` | `CRSDepTime` | string | oui | oui | Depart prevu hhmm, heure locale |
| `crs_arr_time` | `CRSArrTime` | string | oui | oui | Arrivee prevue hhmm, heure locale |
| `dep_time_block` | `DepTimeBlk` | string | oui | oui | Tranche horaire de depart prevue (ex. 0800-0859) |
| `arr_time_block` | `ArrTimeBlk` | string | oui | oui | Tranche horaire d'arrivee prevue |
| `crs_elapsed_time_min` | `CRSElapsedTime` | double | non | oui | Duree prevue (minutes) ; vide pour quelques vols annules (14 cas sur 6 ans) |
| `distance_miles` | `Distance` | double | oui | oui | Distance (miles) |
| `distance_group` | `DistanceGroup` | int | oui | oui | Groupe de distance BTS (tranches de 250 miles) |
| `dep_time` | `DepTime` | string | non | **non** | Depart reel hhmm (vide si annule avant depart) |
| `dep_delay_min` | `DepDelay` | double | non | **non** | Retard au depart (minutes, negatif = en avance) |
| `dep_delay_min_pos` | `DepDelayMinutes` | double | non | **non** | Retard au depart, negatifs ramenes a 0 |
| `dep_del15` | `DepDel15` | int | non | **non** | 1 si retard au depart >= 15 min |
| `taxi_out_min` | `TaxiOut` | double | non | **non** | Roulage au depart (minutes) |
| `wheels_off` | `WheelsOff` | string | non | **non** | Decollage hhmm |
| `wheels_on` | `WheelsOn` | string | non | **non** | Atterrissage hhmm |
| `taxi_in_min` | `TaxiIn` | double | non | **non** | Roulage a l'arrivee (minutes) |
| `arr_time` | `ArrTime` | string | non | **non** | Arrivee reelle hhmm |
| `arr_delay_min` | `ArrDelay` | double | non | **non** | Retard a l'arrivee (minutes) ; vide <=> vol annule ou deroute |
| `arr_delay_min_pos` | `ArrDelayMinutes` | double | non | **non** | Retard a l'arrivee, negatifs ramenes a 0 |
| `arr_del15` | `ArrDel15` | int | non | **non** | 1 si retard a l'arrivee >= 15 min - CIBLE ML proposee (fiche : retard >= 15 min) |
| `actual_elapsed_time_min` | `ActualElapsedTime` | double | non | **non** | Duree reelle (minutes) |
| `air_time_min` | `AirTime` | double | non | **non** | Temps en vol (minutes) |
| `cancelled` | `Cancelled` | int | oui | **non** | 1 si vol annule |
| `cancellation_code` | `CancellationCode` | string | non | **non** | Cause d'annulation : A compagnie, B meteo, C NAS, D securite |
| `diverted` | `Diverted` | int | oui | **non** | 1 si vol deroute |
| `carrier_delay_min` | `CarrierDelay` | double | non | **non** | Retard du a la compagnie |
| `weather_delay_min` | `WeatherDelay` | double | non | **non** | Retard du a la meteo |
| `nas_delay_min` | `NASDelay` | double | non | **non** | Retard du au systeme aerien national |
| `security_delay_min` | `SecurityDelay` | double | non | **non** | Retard du a la securite |
| `late_aircraft_delay_min` | `LateAircraftDelay` | double | non | **non** | Retard du a l'avion precedent |
| `_source` | `_source` | string | oui | - | Source des donnees ('bts') [FICHE] |
| `_source_file` | `_source_file` | string | oui | - | Zip d'origine dans la landing |
| `_ingestion_ts` | `_ingestion_ts` | timestamp | oui | - | Horodatage d'ingestion Bronze [FICHE] |
| `_silver_ts` | *derivee* | timestamp | oui | - | Horodatage de traitement Silver |

## flight_id

SHA-256 (hexadecimal) de la chaine :

`flight_date|carrier_code|flight_number|origin|dest|crs_dep_time`

Exemple : `2024-01-08|9E|4801|LGA|OMA|0856`

## Regles de validation

| Id | Gravite | Regle | Raison |
|---|---|---|---|
| R00 | reject | castable (*) | valeur non convertible dans le type Silver (ex. '1.50' pour un indicateur, date illisible) |
| R01 | reject | not_null (flight_id, flight_date, year, quarter, month, day_of_month, day_of_week, carrier_code, carrier_dot_id, flight_number, origin, origin_airport_id, origin_city, origin_state, dest, dest_airport_id, dest_city, dest_state, crs_dep_time, crs_arr_time, dep_time_block, arr_time_block, distance_miles, distance_group, cancelled, diverted, _source, _source_file, _ingestion_ts, _silver_ts) | champ obligatoire vide |
| R02 | reject | unique (flight_id) | doublon du vol (on garde une seule ligne) |
| R03 | reject | between (flight_date) | date hors periode du projet |
| R04 | reject | consistent_date (flight_date, year, month, day_of_month) | Year/Month/DayofMonth differents de FlightDate |
| R05 | reject | regex (crs_dep_time) | heure de depart prevue invalide |
| R06 | reject | regex (crs_arr_time) | heure d'arrivee prevue invalide |
| R07 | reject | regex (origin, dest) | code aeroport invalide |
| R08 | reject | in_set (cancelled, diverted) | indicateur different de 0/1 |
| R09 | reject | not_both (cancelled, diverted) | vol a la fois annule et deroute |
| R10 | warn | regex (dep_time, wheels_off, wheels_on, arr_time) | heure reelle invalide |
| R11 | warn | in_set (cancellation_code) | code d'annulation inconnu |
| R12 | warn | arr_delay_explained (-) | arr_delay vide sur un vol ni annule ni deroute (0 cas en jan. 2024) |
| R13 | warn | target_consistent (-) | arr_del15 different de (arr_delay_min >= 15) (0 cas en jan. 2024) |
| R14 | warn | between (distance_miles) | distance hors plage plausible |
| R15 | warn | between (arr_delay_min) | retard hors plage habituelle ; des retards reels de plusieurs jours existent (4405 min = 3 j + 85 min) |

Cible ML proposee : `arr_del15`.
Colonnes connues APRES le depart (a exclure des features) : 22.
