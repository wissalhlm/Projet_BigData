"""
Inventaire des fichiers BTS "Reporting Carrier On-Time Performance" (ETAPE 1).

Objectif : decrire les VRAIS fichiers avant de definir le schema commun.
Le script lit chaque zip mensuel SANS le decompresser sur le disque et produit :

  <out>/bts_files_inventory.csv    une ligne par fichier mensuel (volume, lignes, anomalies)
  <out>/bts_columns_inventory.csv  une ligne par colonne (presence par annee, taux de vides, type observe)
  <out>/bts_inventory_summary.md   resume lisible a partager avec Hajar et Wissal

Bibliotheque standard uniquement : ce script tourne avant meme d'installer Spark.

Usage (PowerShell, depuis la racine du depot) :
    python src/batch/ingestion/inventory_bts.py --input data/raw/bts/zip --out docs/data/inventory
    python src/batch/ingestion/inventory_bts.py --input data/raw/bts/zip --out docs/data/inventory --max-rows 20000   # essai rapide
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import re
import sys
import time
import zipfile
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

FILE_PATTERN = re.compile(r"_(\d{4})_(\d{1,2})\.zip$")

# Colonnes "candidates" pour tester une cle de vol. Elles ne sont utilisees QUE si
# elles existent reellement dans le fichier ; sinon le test est saute et signale.
CANDIDATE_KEY = [
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
    "CRSDepTime",
]
TYPE_SAMPLE_ROWS = 50_000  # lignes utilisees pour deviner le type de chaque colonne


def infer_kind(value: str) -> str:
    """Type 'observe' d'une valeur non vide : int, float ou string."""
    try:
        int(value)
        return "int"
    except ValueError:
        pass
    try:
        float(value)
        return "float"
    except ValueError:
        return "string"


def as_flag(value: str) -> bool:
    try:
        return float(value) == 1.0
    except ValueError:
        return False


@dataclass
class FileReport:
    year: int
    month: int
    zip_name: str
    zip_bytes: int
    zip_sha256: str
    csv_name: str = ""
    csv_bytes: int = 0
    n_rows: int = 0
    n_columns: int = 0
    n_unnamed_columns: int = 0
    header_signature: str = ""
    malformed_rows: int = 0
    rows_with_bad_encoding: int = 0
    rows_year_month_mismatch: int = -1  # -1 = colonnes Year/Month absentes
    flightdate_min: str = ""
    flightdate_max: str = ""
    cancelled_rows: int = -1
    diverted_rows: int = -1
    candidate_key_duplicates: int = -1  # -1 = cle candidate non testable
    other_files_in_zip: str = ""
    error: str = ""
    seconds: float = 0.0
    # details par colonne (non exportes dans le CSV fichiers)
    header: list[str] = field(default_factory=list)
    empty_counts: dict[str, int] = field(default_factory=dict)
    kinds: dict[str, set] = field(default_factory=dict)
    examples: dict[str, list] = field(default_factory=dict)


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def profile_zip(path: Path, year: int, month: int, max_rows: int | None) -> FileReport:
    t0 = time.time()
    rep = FileReport(year, month, path.name, path.stat().st_size, sha256_of(path))
    try:
        with zipfile.ZipFile(path) as zf:
            csvs = [i for i in zf.infolist() if i.filename.lower().endswith(".csv")]
            rep.other_files_in_zip = ";".join(
                i.filename for i in zf.infolist() if not i.filename.lower().endswith(".csv")
            )
            if len(csvs) != 1:
                rep.error = f"{len(csvs)} fichiers CSV dans l'archive (1 attendu)"
                return rep
            info = csvs[0]
            rep.csv_name, rep.csv_bytes = info.filename, info.file_size

            with zf.open(info) as raw:
                text = io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="")
                reader = csv.reader(text)
                header = [h.strip() for h in next(reader)]
                rep.header = header
                rep.n_columns = len(header)
                rep.n_unnamed_columns = sum(1 for h in header if h == "")
                rep.header_signature = hashlib.md5("|".join(header).encode()).hexdigest()[:10]

                idx = {name: i for i, name in enumerate(header) if name}
                empty = [0] * len(header)
                kinds = [set() for _ in header]
                examples = [[] for _ in header]

                i_year, i_month = idx.get("Year"), idx.get("Month")
                i_date = idx.get("FlightDate")
                i_canc, i_div = idx.get("Cancelled"), idx.get("Diverted")
                key_idx = [idx[c] for c in CANDIDATE_KEY if c in idx]
                test_key = len(key_idx) == len(CANDIDATE_KEY)
                seen_keys: set = set()
                dups = 0
                mism = 0
                canc = div = 0
                dmin, dmax = None, None

                for n, row in enumerate(reader):
                    if max_rows is not None and n >= max_rows:
                        break
                    rep.n_rows += 1
                    if len(row) != len(header):
                        rep.malformed_rows += 1
                        continue
                    if any("�" in v for v in row):
                        rep.rows_with_bad_encoding += 1
                    for j, v in enumerate(row):
                        v = v.strip()
                        if v == "":
                            empty[j] += 1
                        elif n < TYPE_SAMPLE_ROWS:
                            kinds[j].add(infer_kind(v))
                            if len(examples[j]) < 3 and v not in examples[j]:
                                examples[j].append(v)
                    if i_year is not None and i_month is not None:
                        try:
                            if int(row[i_year]) != year or int(row[i_month]) != month:
                                mism += 1
                        except ValueError:
                            mism += 1
                    if i_date is not None and row[i_date]:
                        d = row[i_date]
                        dmin = d if dmin is None or d < dmin else dmin
                        dmax = d if dmax is None or d > dmax else dmax
                    if i_canc is not None and as_flag(row[i_canc]):
                        canc += 1
                    if i_div is not None and as_flag(row[i_div]):
                        div += 1
                    if test_key:
                        k = tuple(row[j].strip() for j in key_idx)
                        if k in seen_keys:
                            dups += 1
                        else:
                            seen_keys.add(k)

                if i_year is not None and i_month is not None:
                    rep.rows_year_month_mismatch = mism
                rep.flightdate_min, rep.flightdate_max = dmin or "", dmax or ""
                if i_canc is not None:
                    rep.cancelled_rows = canc
                if i_div is not None:
                    rep.diverted_rows = div
                if test_key:
                    rep.candidate_key_duplicates = dups
                rep.empty_counts = {h: empty[j] for j, h in enumerate(header)}
                rep.kinds = {h: kinds[j] for j, h in enumerate(header)}
                rep.examples = {h: examples[j] for j, h in enumerate(header)}
    except (zipfile.BadZipFile, OSError, StopIteration, csv.Error) as exc:
        rep.error = f"{type(exc).__name__}: {exc}"
    rep.seconds = round(time.time() - t0, 1)
    return rep


FILE_FIELDS = [
    "year", "month", "zip_name", "zip_bytes", "zip_sha256", "csv_name", "csv_bytes",
    "n_rows", "n_columns", "n_unnamed_columns", "header_signature", "malformed_rows",
    "rows_with_bad_encoding", "rows_year_month_mismatch", "flightdate_min", "flightdate_max",
    "cancelled_rows", "diverted_rows", "candidate_key_duplicates", "other_files_in_zip",
    "error", "seconds",
]


def write_outputs(reports: list[FileReport], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    ok = [r for r in reports if not r.error]

    with (out / "bts_files_inventory.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FILE_FIELDS)
        w.writeheader()
        for r in reports:
            w.writerow({k: getattr(r, k) for k in FILE_FIELDS})

    # ---- vue par colonne -------------------------------------------------
    col_files: dict[str, list[FileReport]] = defaultdict(list)
    col_positions: dict[str, set] = defaultdict(set)
    for r in ok:
        for pos, h in enumerate(r.header):
            name = h or "<sans_nom>"
            col_files[name].append(r)
            col_positions[name].add(pos)
    all_years = sorted({r.year for r in ok})
    order = {name: min(p) for name, p in col_positions.items()}

    with (out / "bts_columns_inventory.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["position", "column", "files_present", "files_total", "years_present",
                    "positions_seen", "empty_rate", "observed_types", "examples"])
        for name in sorted(col_files, key=lambda c: order[c]):
            rs = col_files[name]
            key = "" if name == "<sans_nom>" else name
            rows = sum(r.n_rows for r in rs)
            empt = sum(r.empty_counts.get(key, 0) for r in rs)
            kinds = set().union(*(r.kinds.get(key, set()) for r in rs))
            ex = []
            for r in rs:
                for v in r.examples.get(key, []):
                    if v not in ex and len(ex) < 3:
                        ex.append(v)
            w.writerow([
                order[name], name, len(rs), len(ok),
                ",".join(str(y) for y in sorted({r.year for r in rs})),
                ",".join(str(p) for p in sorted(col_positions[name])),
                f"{(empt / rows) if rows else 0:.4f}",
                ",".join(sorted(kinds)) or "(toujours vide)",
                " | ".join(ex),
            ])

    # ---- resume markdown ---------------------------------------------------
    signatures: dict[str, list[FileReport]] = defaultdict(list)
    for r in ok:
        signatures[r.header_signature].append(r)
    not_everywhere = [c for c, rs in col_files.items() if len(rs) != len(ok)]

    lines = ["# Inventaire BTS - Reporting Carrier On-Time Performance", ""]
    lines.append(f"- Fichiers analyses : {len(reports)} (erreurs : {len(reports) - len(ok)})")
    lines.append(f"- Annees : {', '.join(map(str, all_years))}")
    lines.append(f"- Lignes totales : {sum(r.n_rows for r in ok):,}".replace(",", " "))
    lines.append(f"- Volume zip : {sum(r.zip_bytes for r in reports) / 1e9:.2f} Go | "
                 f"volume CSV decompresse : {sum(r.csv_bytes for r in ok) / 1e9:.2f} Go")
    lines.append(f"- Variantes d'en-tete (schemas differents) : {len(signatures)}")
    lines.append("")
    lines.append("## Lignes par annee")
    lines.append("")
    lines.append("| Annee | Mois | Lignes | Annules | Deroutes |")
    lines.append("|---|---|---|---|---|")
    for y in all_years:
        ry = [r for r in ok if r.year == y]
        lines.append(f"| {y} | {len(ry)} | {sum(r.n_rows for r in ry):,} | "
                     f"{sum(max(r.cancelled_rows, 0) for r in ry):,} | "
                     f"{sum(max(r.diverted_rows, 0) for r in ry):,} |")
    lines.append("")
    lines.append("## Variantes de schema")
    lines.append("")
    for sig, rs in signatures.items():
        periods = sorted(f"{r.year}-{r.month:02d}" for r in rs)
        lines.append(f"- `{sig}` : {rs[0].n_columns} colonnes, {len(rs)} fichiers "
                     f"({periods[0]} -> {periods[-1]})")
    lines.append("")
    lines.append("## Colonnes absentes d'au moins un fichier")
    lines.append("")
    lines.extend(f"- {c}" for c in not_everywhere) if not_everywhere else lines.append("Aucune.")
    lines.append("")
    lines.append("## Anomalies a examiner")
    lines.append("")
    anomalies = []
    for r in reports:
        p = f"{r.year}-{r.month:02d}"
        if r.error:
            anomalies.append(f"- {p} : ERREUR {r.error}")
            continue
        if r.malformed_rows:
            anomalies.append(f"- {p} : {r.malformed_rows} lignes au mauvais nombre de colonnes")
        if r.rows_with_bad_encoding:
            anomalies.append(f"- {p} : {r.rows_with_bad_encoding} lignes avec caracteres non UTF-8")
        if r.rows_year_month_mismatch > 0:
            anomalies.append(f"- {p} : {r.rows_year_month_mismatch} lignes dont Year/Month != nom du fichier")
        if r.candidate_key_duplicates > 0:
            anomalies.append(f"- {p} : {r.candidate_key_duplicates} doublons sur la cle candidate")
        if r.candidate_key_duplicates == -1:
            anomalies.append(f"- {p} : cle candidate non testable (colonnes manquantes)")
        if r.n_unnamed_columns:
            anomalies.append(f"- {p} : {r.n_unnamed_columns} colonne(s) sans nom dans l'en-tete")
    lines.extend(anomalies or ["Aucune."])
    lines.append("")
    lines.append(f"Cle candidate testee : `{', '.join(CANDIDATE_KEY)}` "
                 "(hypothese a confirmer, pas une decision).")
    (out / "bts_inventory_summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", type=Path, default=Path("data/raw/bts/zip"))
    ap.add_argument("--out", type=Path, default=Path("docs/data/inventory"))
    ap.add_argument("--max-rows", type=int, default=None, help="limite par fichier (essai rapide)")
    args = ap.parse_args(argv)

    files = []
    for p in sorted(args.input.glob("*.zip")):
        m = FILE_PATTERN.search(p.name)
        if m:
            files.append((int(m.group(1)), int(m.group(2)), p))
    files.sort()
    if not files:
        print(f"Aucun zip BTS trouve dans {args.input}", file=sys.stderr)
        return 1

    reports = []
    for year, month, path in files:
        rep = profile_zip(path, year, month, args.max_rows)
        status = rep.error or f"{rep.n_rows:,} lignes, {rep.n_columns} colonnes"
        print(f"[{year}-{month:02d}] {status} ({rep.seconds}s)")
        reports.append(rep)

    write_outputs(reports, args.out)
    print(f"\nRapports ecrits dans {args.out}")
    return 0 if all(not r.error for r in reports) else 2


if __name__ == "__main__":
    sys.exit(main())
