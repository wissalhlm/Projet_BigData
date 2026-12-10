# Stack technique du chemin Batch — versions retenues

Auteur : Samia Jrida (Membre 1 — Data Engineering Batch)
Statut : **proposition**, à valider avec Hajar (infrastructure Docker) et Wissal (MLlib, MLflow).

## 1. Versions

| Composant | Version | Pourquoi |
|---|---|---|
| Python | 3.11 | Plus haute version supportée par Spark 3.5.x |
| Java | 17 (OpenJDK) | Version recommandée pour Spark 3.5.x |
| Apache Spark / PySpark | 3.5.8 | Dernière version de maintenance de la branche 3.5, publiée en janvier 2026 |
| Scala (côté JAR) | 2.12 | Scala par défaut des distributions Spark 3.5 |
| Delta Lake (`delta-spark`) | 3.3.2 | La branche Delta 3.3.x est celle construite pour Spark 3.5 |
| `hadoop-aws` | 3.3.4 | Doit être identique à la version Hadoop embarquée par Spark 3.5 (vérifiée au test 2.4) |
| `aws-java-sdk-bundle` | 1.12.262 | Version de SDK attendue par `hadoop-aws` 3.3.4 |
| Stockage objet | MinIO (voir §3) | Exigé par l'architecture de la fiche |
| MLflow (client + serveur) | 2.19.0 | Suivi d'expériences + registre (M3) ; `ghcr.io/mlflow/mlflow:v2.19.0` |
| Apache Airflow | 2.10.5 (image `apache/airflow:2.10.5-python3.11`) | Orchestrateur du pipeline (M3) |

## 2. Pourquoi Spark 3.5 plutôt que Spark 4.x

- Delta 4.1 et suivants ne supportent plus Spark 3.5. À l'inverse, la branche Delta 3.3.x reste la paire stable de Spark 3.5.
- Spark 3.5 + Delta 3.3 est la combinaison la plus documentée : tutoriels, Great Expectations, exemples MinIO/S3A.
- Un seul impératif : **les trois membres utilisent les mêmes versions**. Le batch (Samia), le streaming (Hajar) et le ML (Wissal) écrivent et lisent les mêmes tables Delta.

Si l'équipe choisit Spark 4.x, la paire devient Spark 4.0.x + Delta 4.0.x, avec Scala 2.13. Le code PySpark change peu, mais toutes les versions de ce tableau changent ensemble.

## 3. Point d'attention : MinIO

L'édition communautaire de MinIO n'est plus maintenue :

- les images Docker officielles ne sont plus publiées depuis octobre 2025 ;
- le dépôt a été archivé le 13 février 2026.

L'image `minio/minio:latest` utilisée dans la plupart des tutoriels peut donc ne plus se télécharger. Options à décider avec Hajar :

1. Image MinIO maintenue par un tiers, par exemple `cgr.dev/chainguard/minio` (gratuite). **Option proposée pour le développement.**
2. Dernière image officielle figée, si elle est encore disponible dans un registre accessible.
3. Autre stockage compatible S3 (SeaweedFS, Garage…). Le code Spark ne change pas : seule l'URL de l'endpoint S3 change.

Le code batch n'utilise que le protocole S3 (`s3a://`). Il reste donc indépendant de ce choix.

## 4. Règles communes

- Versions figées (`==`) dans `requirements.txt` et dans les Dockerfile. Jamais de `latest` pour Spark ni pour Delta.
- Identifiants MinIO et PostgreSQL uniquement dans `.env` (non versionné). Seul `.env.example` est versionné.
- Spark tourne dans Docker (mode `local[*]` pour le développement batch). On évite ainsi l'installation de Java, Hadoop et `winutils` sous Windows.
