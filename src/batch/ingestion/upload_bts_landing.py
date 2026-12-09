"""
ETAPE 3 - Depot des fichiers BTS ORIGINAUX dans MinIO (bucket landing).

Chaque zip mensuel est copie tel quel (jamais modifie, jamais decompresse) vers :

    s3://flightdelay-landing/bts/year=AAAA/month=MM/<nom original du zip>

L'empreinte SHA-256 du fichier est enregistree dans les metadonnees de l'objet.
Le script est idempotent :
  - objet deja present avec la meme empreinte -> saute ;
  - objet present avec une empreinte DIFFERENTE -> refus (la landing est immuable).

Un manifeste du depot est ecrit dans s3://flightdelay-landing/bts/_manifests/.

Usage (depuis la racine du depot, via le conteneur) :
    dcb exec spark-batch python src/batch/ingestion/upload_bts_landing.py --years 2024 --months 1
    dcb exec spark-batch python src/batch/ingestion/upload_bts_landing.py            # 2020 -> 2025
    dcb exec spark-batch python src/batch/ingestion/upload_bts_landing.py --verify-only
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from botocore.exceptions import ClientError

from scripts.minio.create_buckets import s3_client
from src.common import config

LOCAL_DIR = Path("data/raw/bts/zip")
PREFIX = "bts"
FILE_PATTERN = re.compile(r"_(\d{4})_(\d{1,2})\.zip$")


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def object_key(year: int, month: int, file_name: str) -> str:
    return f"{PREFIX}/year={year}/month={month:02d}/{file_name}"


def remote_sha(s3, key: str) -> tuple[str | None, int | None]:
    """(sha256 stocke, taille) de l'objet, ou (None, None) s'il n'existe pas."""
    try:
        head = s3.head_object(Bucket=config.LANDING_BUCKET, Key=key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None, None
        raise
    return head.get("Metadata", {}).get("sha256"), head["ContentLength"]


def local_files(years: list[int], months: list[int]) -> list[tuple[int, int, Path]]:
    found = []
    for p in sorted(LOCAL_DIR.glob("*.zip")):
        m = FILE_PATTERN.search(p.name)
        if m and int(m.group(1)) in years and int(m.group(2)) in months:
            found.append((int(m.group(1)), int(m.group(2)), p))
    return sorted(found)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    ap.add_argument("--verify-only", action="store_true", help="ne depose rien, verifie seulement")
    args = ap.parse_args(argv)

    files = local_files(args.years, args.months)
    expected = len(args.years) * len(args.months)
    if not files:
        print(f"Aucun zip BTS trouve dans {LOCAL_DIR.resolve()}", file=sys.stderr)
        return 1
    if len(files) != expected:
        print(f"ATTENTION : {len(files)} fichiers locaux pour {expected} mois demandes")

    s3 = s3_client()
    rows, errors = [], 0
    run_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    for year, month, path in files:
        key = object_key(year, month, path.name)
        sha = sha256_of(path)
        size = path.stat().st_size
        r_sha, r_size = remote_sha(s3, key)

        if r_sha == sha and r_size == size:
            status = "already_present"
        elif r_sha is not None or r_size is not None:
            status = "CONFLICT"  # objet existant different : on ne l'ecrase jamais
            errors += 1
        elif args.verify_only:
            status = "MISSING"
            errors += 1
        else:
            s3.upload_file(
                str(path), config.LANDING_BUCKET, key,
                ExtraArgs={"Metadata": {"sha256": sha, "source": "bts-transtats-prezip",
                                        "uploaded_at": run_at}},
            )
            r_sha, r_size = remote_sha(s3, key)
            if r_sha == sha and r_size == size:
                status = "uploaded"
            else:
                status = "VERIFY_FAILED"
                errors += 1

        print(f"[{status:15s}] {year}-{month:02d}  s3://{config.LANDING_BUCKET}/{key}")
        rows.append({"year": year, "month": month, "file_name": path.name, "s3_key": key,
                     "bytes": size, "sha256": sha, "status": status, "run_at": run_at})

    if not args.verify_only:
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
        manifest_key = f"{PREFIX}/_manifests/landing_upload_{run_at.replace(':', '')}.csv"
        s3.put_object(Bucket=config.LANDING_BUCKET, Key=manifest_key, Body=buf.getvalue().encode())
        print(f"\nManifeste : s3://{config.LANDING_BUCKET}/{manifest_key}")

    counts: dict[str, int] = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    total_gb = sum(r["bytes"] for r in rows) / 1e9
    print(f"Fichiers : {len(rows)} | {counts} | volume : {total_gb:.2f} Go | erreurs : {errors}")
    return 0 if errors == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
