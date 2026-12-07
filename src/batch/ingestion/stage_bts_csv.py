"""
ETAPE 4.2 - Preparation des CSV BTS lisibles par Spark (zone staging).

Spark ne lit pas les .zip. Ce script lit chaque zip ORIGINAL depuis la landing MinIO
(sans le modifier) et ecrit son CSV, compresse en gzip, dans :

    s3://flightdelay-lake/staging/bts_csv/year=AAAA/month=MM/bts_AAAA_MM.csv.gz

- Les octets du CSV sont recopies a l'identique (aucune modification du contenu).
- L'empreinte SHA-256 du zip est reverifiee avant traitement.
- Le nombre de lignes de donnees est compte et stocke dans les metadonnees de l'objet.
- Idempotent : un mois deja prepare a partir du meme zip est saute.

Usage :
    dcb exec spark-batch python src/batch/ingestion/stage_bts_csv.py --years 2024 --months 1
    dcb exec spark-batch python src/batch/ingestion/stage_bts_csv.py              # 2020 -> 2025
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import shutil
import sys
import tempfile
import time
import zipfile
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from scripts.minio.create_buckets import s3_client
from src.common import config

LANDING_PREFIX = "bts"
STAGING_PREFIX = "staging/bts_csv"


def staging_key(year: int, month: int) -> str:
    return f"{STAGING_PREFIX}/year={year}/month={month:02d}/bts_{year}_{month:02d}.csv.gz"


def find_landing_zip(s3, year: int, month: int) -> str | None:
    prefix = f"{LANDING_PREFIX}/year={year}/month={month:02d}/"
    resp = s3.list_objects_v2(Bucket=config.LANDING_BUCKET, Prefix=prefix)
    keys = [o["Key"] for o in resp.get("Contents", []) if o["Key"].endswith(".zip")]
    return keys[0] if len(keys) == 1 else None


def head_or_none(s3, bucket: str, key: str) -> dict | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def stage_month(s3, year: int, month: int, run_at: str) -> dict:
    row = {"year": year, "month": month, "landing_key": "", "staging_key": staging_key(year, month),
           "source_sha256": "", "csv_name": "", "csv_rows": "", "gz_bytes": "", "status": "", "seconds": ""}
    t0 = time.time()

    landing_key = find_landing_zip(s3, year, month)
    if landing_key is None:
        row["status"] = "MISSING_IN_LANDING"
        return row
    row["landing_key"] = landing_key
    expected_sha = s3.head_object(Bucket=config.LANDING_BUCKET, Key=landing_key)["Metadata"].get("sha256", "")
    row["source_sha256"] = expected_sha

    existing = head_or_none(s3, config.LAKE_BUCKET, row["staging_key"])
    if existing and existing["Metadata"].get("source_sha256") == expected_sha:
        row.update(status="already_staged", csv_rows=existing["Metadata"].get("csv_rows", ""),
                   csv_name=existing["Metadata"].get("csv_name", ""), gz_bytes=existing["ContentLength"])
        return row

    # 1. Lecture du zip original depuis la landing + verification de l'empreinte
    data = s3.get_object(Bucket=config.LANDING_BUCKET, Key=landing_key)["Body"].read()
    if hashlib.sha256(data).hexdigest() != expected_sha:
        row["status"] = "SHA256_MISMATCH"
        return row

    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        csv_entries = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(csv_entries) != 1:
            row["status"] = f"BAD_ZIP_{len(csv_entries)}_CSV"
            return row
        row["csv_name"] = csv_entries[0]

        # 2. Recopie des octets du CSV dans un fichier gzip temporaire + comptage des lignes
        newlines = 0
        last_byte = b""
        with tempfile.TemporaryFile() as tmp:
            with zf.open(csv_entries[0]) as src, gzip.GzipFile(fileobj=tmp, mode="wb", compresslevel=5) as gz:
                for chunk in iter(lambda: src.read(1 << 20), b""):
                    newlines += chunk.count(b"\n")
                    last_byte = chunk[-1:]
                    gz.write(chunk)
            total_lines = newlines + (0 if last_byte == b"\n" else 1)
            csv_rows = total_lines - 1  # moins la ligne d'en-tete
            row["gz_bytes"] = tmp.tell()
            tmp.seek(0)

            # 3. Ecriture dans la zone staging
            s3.upload_fileobj(tmp, config.LAKE_BUCKET, row["staging_key"], ExtraArgs={"Metadata": {
                "source_key": landing_key, "source_sha256": expected_sha, "csv_name": row["csv_name"],
                "csv_rows": str(csv_rows), "staged_at": run_at}})
    row.update(csv_rows=csv_rows, status="staged", seconds=round(time.time() - t0, 1))
    return row


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    args = ap.parse_args(argv)

    s3 = s3_client()
    run_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = []
    for year in args.years:
        for month in args.months:
            r = stage_month(s3, year, month, run_at)
            print(f"[{r['status']:16s}] {year}-{month:02d}  lignes={r['csv_rows']}  gz={r['gz_bytes']}  ({r['seconds']}s)")
            rows.append(r)

    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
    manifest_key = f"{STAGING_PREFIX}/_manifests/staging_{run_at.replace(':', '')}.csv"
    s3.put_object(Bucket=config.LAKE_BUCKET, Key=manifest_key, Body=buf.getvalue().encode())

    ok = [r for r in rows if r["status"] in ("staged", "already_staged")]
    total_rows = sum(int(r["csv_rows"]) for r in ok if r["csv_rows"] != "")
    total_gb = sum(int(r["gz_bytes"]) for r in ok if r["gz_bytes"] != "") / 1e9
    errors = len(rows) - len(ok)
    print(f"\nManifeste : s3://{config.LAKE_BUCKET}/{manifest_key}")
    print(f"Mois : {len(rows)} | prepares : {len(ok)} | lignes : {total_rows:,} | volume gz : {total_gb:.2f} Go | erreurs : {errors}")
    return 0 if errors == 0 else 2


if __name__ == "__main__":
    sys.exit(main())
