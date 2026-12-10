"""Telecharge les fichiers mensuels BTS "Reporting Carrier On-Time
Performance" (zip officiels transtats.bts.gov) — equivalent Python du
script PowerShell scripts/bts/download_bts.ps1, pour pouvoir tourner dans
le conteneur (DAG Airflow).

- Idempotent : un zip deja present et valide n'est pas retelecharge.
- Chaque zip est verifie (presence d'un CSV) et son SHA-256 est ecrit dans
  data/raw/bts/zip/_download_manifest.csv (meme format que le .ps1).

    dcb exec spark-batch python scripts/bts/download_bts.py --start-year 2020 --end-year 2025
    dcb exec spark-batch python scripts/bts/download_bts.py --years 2025 --months 1   # test rapide
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import sys
import time
import zipfile
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

BASE_URL = "https://transtats.bts.gov/PREZIP"
PREFIX = "On_Time_Reporting_Carrier_On_Time_Performance_1987_present"
LOCAL_DIR = Path("data/raw/bts/zip")


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def zip_valid(path: Path) -> bool:
    try:
        with zipfile.ZipFile(path) as z:
            return any(n.lower().endswith(".csv") for n in z.namelist())
    except (zipfile.BadZipFile, OSError):
        return False


def download(url: str, target: Path, retries: int = 3) -> bool:
    tmp = target.with_suffix(".part")
    for attempt in range(1, retries + 1):
        try:
            with urlopen(url, timeout=120) as resp, tmp.open("wb") as out:
                while chunk := resp.read(1 << 20):
                    out.write(chunk)
            tmp.replace(target)
            return True
        except (URLError, OSError) as e:
            print(f"    tentative {attempt}/{retries} : {e}")
            time.sleep(5 * attempt)
    tmp.unlink(missing_ok=True)
    return False


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start-year", type=int, default=2020)
    ap.add_argument("--end-year", type=int, default=2025)
    ap.add_argument("--years", type=int, nargs="+", help="annees precisés (remplace start/end)")
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    ap.add_argument("--out-dir", default=str(LOCAL_DIR))
    args = ap.parse_args(argv)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    years = args.years or list(range(args.start_year, args.end_year + 1))
    manifest = out_dir / "_download_manifest.csv"

    results = []
    for year in years:
        for month in args.months:
            name = f"{PREFIX}_{year}_{month}.zip"
            target = out_dir / name
            url = f"{BASE_URL}/{name}"
            if target.exists() and zip_valid(target):
                status = "already_present"
            elif download(url, target):
                status = "downloaded" if zip_valid(target) else "INVALID"
            else:
                status = "FAILED"
            sha = sha256_of(target) if target.exists() and zip_valid(target) else ""
            results.append({"file": name, "url": url, "status": status,
                            "sha256": sha, "size_bytes": target.stat().st_size if target.exists() else 0})
            print(f"[{status:>16}] {name}")

    with manifest.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["file", "url", "status", "sha256", "size_bytes"])
        w.writeheader()
        w.writerows(results)

    failed = [r for r in results if r["status"] in ("FAILED", "INVALID")]
    print(f"\n{len(results) - len(failed)}/{len(results)} fichiers OK — manifeste : {manifest}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
