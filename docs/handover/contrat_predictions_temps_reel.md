# Contrat : prédictions temps réel → portail (page « Temps réel »)

> Fiche, section 3 : « Rejeu de vols BTS — topic `flight-events` — vols envoyés un par un, au rythme
> d'une horloge simulée — prédiction des retards en continu ». Tâche commune « Intégration du modèle
> dans le streaming » (M2 + M3). Rédigé par Samia (M1) à partir du commit `c809b50` de Hajar (M2).

## 1. Chaîne actuelle (commit `c809b50`)

```
producer_bts_mock.py ──► Kafka « flight-events » ──► spark_ml_stream.py
     (vols de test)                                   + modèle MLflow « Production »
                         ──► s3a://gold/predictions_stream (Delta) + public.gold_predictions_stream (PostgreSQL)
                         ──► portail, page « Temps réel » (mode flux, actualisé toutes les 5 s)
```

Tant que `public.gold_predictions_stream` n'existe pas, le portail passe en **mode démo** : il rejoue
lui-même `public.gold_predictions` (prédictions batch 2025) avec une horloge simulée, signalé à l'écran.

## 2. Colonnes lues par le portail dans `gold_predictions_stream`

| Colonne | Utilisation dans le portail |
|---|---|
| `flight_id` | suivi du vol sélectionné |
| `flight_date`, `year` | date du vol ; contexte historique calculé sur les années **avant** `year` |
| `carrier_code`, `flight_number` | colonne « Vol » (ex. `AA 651`) |
| `origin`, `dest` | trajet et contexte historique du trajet |
| `crs_dep_time` (hhmm) | heure prévue et tranche horaire BTS du contexte |
| `prob_1`, `prediction` | barre de risque, badge 🟢 / 🟠, décision du modèle |
| `predicted_at` | tri du tableau (derniers vols reçus en haut) |
| `arr_del15` *(optionnelle)* | résultat réel et verdict « prédiction correcte / incorrecte » — affiché dès que la colonne existe |

## 3. Écarts relevés dans le commit `c809b50` (à traiter par M2 / M3)

| # | Constat | Impact | Proposition |
|---|---|---|---|
| 1 | ⚠️ `create_temp_model.py` entraîne un modèle sur **2 lignes** et le met en **Production** avec `archive_existing_versions=True` | **archive le vrai modèle GBT v1 de Wissal** (F1 0,406) dans le registre MLflow | ne pas l'exécuter sur l'environnement commun ; réserver à un registre de test, ou supprimer |
| 2 | `producer_bts_mock.py` envoie **un vol de test** (2026-12-09, JFK → LAX) en boucle, numéro de vol aléatoire, `flight_id` identique | pas encore le rejeu prévu par la fiche ; tous les messages ont le même `flight_id` | rejouer les vols 2025 de `silver/bts_flights` dans l'ordre `flight_date`, `crs_dep_time` |
| 3 | `dep_time_block` = `"0800"` dans le mock | format différent de BTS (`"0800-0859"`) : catégorie inconnue pour le modèle | reprendre la valeur Silver (le portail recalcule la tranche depuis `crs_dep_time`) |
| 4 | Identifiants MinIO / PostgreSQL écrits dans le code, base `postgres`, buckets `s3a://gold/...` | ne fonctionne pas dans le Docker Compose unifié | variables d'environnement, base `flightdelay`, `s3a://flightdelay-lake/gold/...` (voir `docs/architecture/docker_compose_unifie.md`, section 5) |
| 5 | `spark.jars.packages` : `delta-core_2.12:2.4.0`, `mlflow-spark 2.17.2` | Delta 2.4 incompatible avec Spark 3.5 ; téléchargement au démarrage | retirer : Delta 3.3.2, Kafka et JDBC sont déjà dans l'image commune |
| 6 | Pas de résultat réel (`arr_del15`) ni d'horloge simulée | le portail ne peut pas afficher « prédiction correcte / incorrecte » en mode flux | ajouter `arr_del15` (vol rejoué = résultat connu) et une heure simulée |
