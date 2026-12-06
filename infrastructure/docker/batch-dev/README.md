# Environnement de développement Batch (Membre 1)

Spark 3.5.8 + Delta Lake 3.3.2 + MinIO (S3), pour développer et tester le chemin batch
(Bronze, Silver, Gold) sur un poste Windows.
Versions et choix : `docs/architecture/batch_stack_versions.md`.

Cet environnement **ne remplace pas** l'infrastructure commune (Docker Compose de Hajar).
Le code batch reste identique d'un environnement à l'autre : seules les variables
`S3_ENDPOINT`, `S3_ACCESS_KEY` et `S3_SECRET_KEY` changent.

## Contenu

| Fichier | Rôle |
|---|---|
| `Dockerfile` | Image `flightdelay/spark-batch` : Python 3.11, Java 17, PySpark, delta-spark, JAR Delta + S3A vérifiés (SHA-1) |
| `docker-compose.yml` | Services `minio` (ports 9000/9001) et `spark-batch` (dépôt monté dans `/workspace`, port 4040) |
| `requirements-batch.txt` | Dépendances Python figées |
| `.env.example` | Modèle d'identifiants → copier en `.env` (jamais commité) |

## Première installation (PowerShell, racine du dépôt)

```powershell
Copy-Item infrastructure\docker\batch-dev\.env.example infrastructure\docker\batch-dev\.env
notepad infrastructure\docker\batch-dev\.env   # utilisateur >= 3 caractères, mot de passe >= 8 (lettres, chiffres, - _)

function dcb { docker compose -f infrastructure/docker/batch-dev/docker-compose.yml --env-file infrastructure/docker/batch-dev/.env @args }

dcb up -d --build
dcb exec spark-batch python scripts/minio/create_buckets.py
dcb exec spark-batch python scripts/checks/smoke_test_delta_minio.py   # doit afficher : TOUT EST OK
```

Console MinIO : http://localhost:9001 — Interface Spark (pendant un job) : http://localhost:4040

## Usage courant

```powershell
function dcb { docker compose -f infrastructure/docker/batch-dev/docker-compose.yml --env-file infrastructure/docker/batch-dev/.env @args }

dcb start                     # démarrer
dcb ps                        # état
dcb exec spark-batch python <script.py>
dcb logs minio --tail 30      # diagnostic
dcb stop                      # arrêter (libère la RAM, garde les données)
```

⚠️ **Ne jamais lancer `dcb down -v`** : l'option `-v` supprime le volume MinIO, donc tout le Data Lake.

## Organisation du stockage

| Bucket | Contenu |
|---|---|
| `flightdelay-landing` | Fichiers sources originaux, jamais modifiés (`bts/…`) |
| `flightdelay-lake` | Tables Delta : `bronze/`, `silver/`, `gold/` |

Chemins définis dans `src/common/config.py` ; session Spark commune dans `src/common/spark_session.py`.
