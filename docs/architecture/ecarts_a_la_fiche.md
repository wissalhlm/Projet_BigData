# Écarts à la fiche de proposition et choix assumés

Bilan établi avant la soutenance, en comparant la fiche (sections 3, 5 et 6) au dépôt.

| Point de la fiche | Ce qui est réalisé | Pourquoi |
|---|---|---|
| Kafka Connect rejoue les vols BTS dans `flight-events` | Un producteur Python, `src/streaming/producer_bts_replay.py`, lit Silver et rejoue les vols 2025 selon une horloge simulée (`--speed`, `--limit`). | Même résultat. Le producteur Python s'appuie sur Silver, donc sur des vols déjà nettoyés, et envoie aussi la cible réelle `arr_del15` pour comparer la prédiction et la réalité. Un connecteur Kafka Connect ajoutait un service sans bénéfice pour la démonstration. |
| Module de nettoyage PySpark unique, partagé par les deux chemins | `src/common/cleaning.py` nettoie les vols BTS, et les vols rejoués sortent de Silver, donc de ce module. Les positions OpenSky ont leurs propres règles dans `spark_pipeline.py`. | OpenSky n'a pas le même schéma que BTS (positions et non vols). Ses règles sont différentes : coordonnées présentes, indicatif de compagnie. |
| Réconciliation : lignes provisoires du flux, remplacées par le batch via un MERGE Delta | `src/streaming/reconcile_flights.py` : les vols notés par le flux entrent en provisoire dans `gold/flights_status`, puis un MERGE sur `flight_id` les remplace par les valeurs consolidées de Silver (`is_provisional = false`). La table est exportée dans `gold_flights_status`, et la tâche Airflow `reconcile_stream` la lance après `ml_predict`. | Conforme à la fiche. Comme le rejeu porte sur des vols 2025 déjà présents dans Silver, ils sont consolidés dès le premier lancement. |
| Grafana : messages reçus, rejets, vols à risque, trafic et météo | Dashboard « FlightDelay - Streaming OpenSky » : positions reçues, rejets (positions invalides, avions non commerciaux), vols notés et vols à risque, carte du trafic, météo METAR, réconciliation. | Conforme. |
| OpenSky : seuls les vols commerciaux sont conservés, données brutes supprimées après 30 jours | Filtre des indicatifs de compagnie à l'entrée (`spark_pipeline.py`), puis purge nocturne : DAG `opensky_retention`, qui lance `retention_opensky.py` puis un VACUUM Delta. | Conforme. |
| Identifiants API dans des variables d'environnement | Tous les scripts lisent le fichier `.env`. Les anciens scripts de test, qui contenaient des identifiants, ont été supprimés. | Conforme. |
| Grafana et METAR alimentent l'analyse météo | La météo METAR est captée, stockée et affichée (Grafana, portail), mais n'est pas une variable du modèle. | Il faudrait l'historique météo 2022–2025 de tous les aéroports américains : c'est une perspective du projet. |

Restent partiels, et présentés comme tels dans le portail (page Gouvernance) : la traçabilité du flux (pas d'empreinte par message), les rôles PostgreSQL et Superset distincts, et la pseudonymisation en Bronze.
