"""Enchainement du pipeline ML du Membre 3, dans l'ordre, en une commande.  [M3 - Wissal]

Memes principes que src/batch/run_batch.py : une session Spark par etape
(processus separe), arret a la premiere erreur, code retour != 0.

Etapes disponibles (ordre fixe) :
  features  silver -> gold/ml_features (Delta)              src/ml/features/build_features.py
  train     LR + GBT sur 2022-2024, evalue sur 2025, MLflow src/ml/training/train_model.py
  register  meilleur run -> registre MLflow (etape Production)  src/ml/model_registry/register_model.py
  predict   modele Production -> gold/predictions -> PostgreSQL src/ml/prediction/predict.py

Exemples :
    dcb exec spark-batch python -m src.ml.run_ml --steps features --years 2022 2023 2024 2025
    dcb exec spark-batch python -m src.ml.run_ml --steps train register predict --sample-fraction 0.05
    dcb exec spark-batch python -m src.ml.run_ml --dry-run
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

STEPS = ["features", "train", "register", "predict"]
MODULES = {
    "features": "src.ml.features.build_features",
    "train": "src.ml.training.train_model",
    "register": "src.ml.model_registry.register_model",
    "predict": "src.ml.prediction.predict",
}
ACCEPTS_YEARS = {"features"}


def build_commands(steps: list[str], years: list[int] | None = None,
                   sample_fraction: float | None = None,
                   models: list[str] | None = None,
                   select_by: str | None = None,
                   metric: str | None = None,
                   predict_year: int | None = None,
                   skip_pg: bool = False) -> list[tuple[str, list[str]]]:
    unknown = [s for s in steps if s not in STEPS]
    if unknown:
        raise ValueError(f"Etapes inconnues : {unknown} (possibles : {STEPS})")
    ordered = [s for s in STEPS if s in steps]
    cmds = []
    for step in ordered:
        cmd = [sys.executable, "-m", MODULES[step]]
        if step == "features" and years:
            cmd += ["--years", *map(str, years)]
        if step == "train":
            if sample_fraction is not None:
                cmd += ["--sample-fraction", str(sample_fraction)]
            if models:
                cmd += ["--models", *models]
            if select_by:
                cmd += ["--select-by", select_by]
        if step == "register" and metric:
            cmd += ["--metric", metric]
        if step == "predict":
            if predict_year is not None:
                cmd += ["--year", str(predict_year)]
            if skip_pg:
                cmd += ["--skip-pg"]
        cmds.append((step, cmd))
    return cmds


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--steps", nargs="+", default=STEPS, help=f"parmi {STEPS}")
    ap.add_argument("--years", type=int, nargs="+",
                    help="annees pour l'etape features (defaut : 2022-2025)")
    ap.add_argument("--sample-fraction", type=float,
                    help="fraction du train (defaut du script : 0.05)")
    ap.add_argument("--models", nargs="+", choices=["lr", "gbt"])
    ap.add_argument("--select-by", choices=["f1", "auc"])
    ap.add_argument("--metric", choices=["f1", "auc", "precision", "recall"],
                    help="metrique de selection pour le registre (defaut : f1)")
    ap.add_argument("--predict-year", type=int, help="annee pour predict (defaut : 2025)")
    ap.add_argument("--skip-pg", action="store_true", help="predict sans export PostgreSQL")
    ap.add_argument("--dry-run", action="store_true", help="affiche les commandes sans les lancer")
    args = ap.parse_args(argv)

    plan = build_commands(args.steps, args.years, args.sample_fraction, args.models,
                          args.select_by, args.metric, args.predict_year, args.skip_pg)
    for step, cmd in plan:
        print(f"[PLAN ] {step:9s} {' '.join(cmd[1:])}")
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
            print(f"\nPipeline ML arrete a l'etape '{step}'.")
            return rc
    print(f"\nPIPELINE ML TERMINE : {len(plan)} etape(s) | {(time.time() - t_start) / 60:.1f} min")
    return 0


if __name__ == "__main__":
    sys.exit(main())
