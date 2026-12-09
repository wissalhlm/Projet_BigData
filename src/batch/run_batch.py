"""
Enchainement du pipeline batch du Membre 1, dans l'ordre, en une seule commande.

[MA PROPOSITION] : point d'entree unique pour le DAG Airflow de Wissal (fiche : orchestration M3).
Chaque etape est lancee dans un processus separe (une session Spark par etape) ; le pipeline
s'arrete a la premiere etape en echec et renvoie un code d'erreur.

Etapes disponibles (ordre fixe) :
  stage    landing (zips) -> CSV gzip lisibles par Spark       src/batch/ingestion/stage_bts_csv.py
  bronze   CSV -> Bronze Delta                                 src/batch/bronze/bronze_bts.py
  silver   Bronze -> Silver + quarantaine                      src/batch/silver/silver_bts.py
  quality  Great Expectations sur Silver                       src/quality/validate_silver.py
  gold     cube analytique Spark SQL                           src/batch/gold/gold_cube.py
  export   Gold -> PostgreSQL                                  src/batch/gold/export_gold_postgres.py

Exemples :
    dcb exec spark-batch python -m src.batch.run_batch --years 2025 --months 12          # un nouveau mois
    dcb exec spark-batch python -m src.batch.run_batch --steps gold export                # recalcul du Gold
    dcb exec spark-batch python -m src.batch.run_batch --years 2025 --dry-run             # affiche le plan
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

STEPS = ["stage", "bronze", "silver", "quality", "gold", "export"]
MODULES = {
    "stage": "src.batch.ingestion.stage_bts_csv",
    "bronze": "src.batch.bronze.bronze_bts",
    "silver": "src.batch.silver.silver_bts",
    "quality": "src.quality.validate_silver",
    "gold": "src.batch.gold.gold_cube",
    "export": "src.batch.gold.export_gold_postgres",
}
ACCEPTS_YEARS = {"stage", "bronze", "silver", "quality"}
ACCEPTS_MONTHS = {"stage", "bronze", "silver"}


def build_commands(steps: list[str], years: list[int] | None, months: list[int] | None) -> list[tuple[str, list[str]]]:
    unknown = [s for s in steps if s not in STEPS]
    if unknown:
        raise ValueError(f"Etapes inconnues : {unknown} (possibles : {STEPS})")
    ordered = [s for s in STEPS if s in steps]          # l'ordre du pipeline est toujours respecte
    cmds = []
    for step in ordered:
        cmd = [sys.executable, "-m", MODULES[step]]
        if years and step in ACCEPTS_YEARS:
            cmd += ["--years", *map(str, years)]
        if months and step in ACCEPTS_MONTHS:
            cmd += ["--months", *map(str, months)]
        cmds.append((step, cmd))
    return cmds


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--steps", nargs="+", default=STEPS, help=f"parmi {STEPS}")
    ap.add_argument("--years", type=int, nargs="+", help="annees a traiter (stage, bronze, silver, quality)")
    ap.add_argument("--months", type=int, nargs="+", help="mois a traiter (stage, bronze, silver)")
    ap.add_argument("--dry-run", action="store_true", help="affiche les commandes sans les lancer")
    args = ap.parse_args(argv)

    if any(s in ACCEPTS_YEARS for s in args.steps) and not args.years:
        ap.error("--years est obligatoire pour stage/bronze/silver/quality (evite de relancer 6 ans par erreur)")

    plan = build_commands(args.steps, args.years, args.months)
    for step, cmd in plan:
        print(f"[PLAN ] {step:8s} {' '.join(cmd[1:])}")
    if args.dry_run:
        return 0

    t_start = time.time()
    for step, cmd in plan:
        t0 = time.time()
        print(f"\n===== {step} =====", flush=True)
        rc = subprocess.run(cmd).returncode
        status = "OK" if rc == 0 else f"ECHEC (code {rc})"
        print(f"[{status}] {step} ({(time.time() - t0) / 60:.1f} min)", flush=True)
        if rc != 0:
            print(f"\nPipeline arrete a l'etape '{step}'.")
            return rc
    print(f"\nPIPELINE TERMINE : {len(plan)} etape(s) | {(time.time() - t_start) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    sys.exit(main())
