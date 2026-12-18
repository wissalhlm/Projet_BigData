"""Enregistrement du meilleur modele dans le registre MLflow.             [M3 - Wissal]

Fiche : "le modele retenu est versionne dans MLflow". Recherche le meilleur
run de l'experience (selon la metrique), l'enregistre sous le nom
flightdelay-arr-delay et fait transiter la version a l'etape Production.
C'est cette version que predict.py et (avec Hajar) le streaming chargeront
via models:/flightdelay-arr-delay/Production.

    dcb exec spark-batch python -m src.ml.model_registry.register_model --metric f1
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from src.ml import spec

REPORT_PATH = Path("reports/ml/registered_model.json")


def best_run(experiment_name: str, metric: str):
    """Run de l'experience avec la meilleure metrique (tri MLflow)."""
    import mlflow
    exp = mlflow.get_experiment_by_name(experiment_name)
    if exp is None:
        raise RuntimeError(f"Experience MLflow introuvable : {experiment_name} "
                           f"(lancer d'abord train_model)")
    # MLflow n'a pas d'operateur IS NOT NULL : >= 0 selectionne les runs
    # qui portent la metrique (f1/auc/precision/recall sont toujours >= 0).
    runs = mlflow.search_runs(
        experiment_ids=[exp.experiment_id],
        filter_string=f"metrics.{metric} >= 0",
        order_by=[f"metrics.{metric} DESC"],
        max_results=1)
    if runs.empty:
        raise RuntimeError(f"Aucun run avec la metrique '{metric}' dans {experiment_name}")
    return runs.iloc[0]


def register(metric: str = "f1", model_name: str = spec.MODEL_NAME,
             stage: str = spec.MODEL_STAGE, experiment: str = spec.EXPERIMENT_NAME) -> dict:
    import mlflow
    from mlflow import MlflowClient

    row = best_run(experiment, metric)
    run_id, value = row["run_id"], row[f"metrics.{metric}"]
    print(f"Meilleur run : {run_id} ({metric}={value})")

    result = mlflow.register_model(f"runs:/{run_id}/model", model_name)
    version = result.version
    client = MlflowClient()
    client.transition_model_version_stage(
        name=model_name, version=version, stage=stage, archive_existing_versions=True)

    info = {
        "model_name": model_name,
        "version": version,
        "stage": stage,
        "run_id": run_id,
        "metric": metric,
        "metric_value": float(value),
        "model_uri": f"models:/{model_name}/{stage}",
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(info, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Modele enregistre : {info['model_uri']} (v{version}) -> {REPORT_PATH}")
    return info


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--experiment", default=spec.EXPERIMENT_NAME)
    ap.add_argument("--metric", choices=["f1", "auc", "precision", "recall"], default="f1")
    ap.add_argument("--model-name", default=spec.MODEL_NAME)
    ap.add_argument("--stage", default=spec.MODEL_STAGE)
    args = ap.parse_args(argv)

    import mlflow
    mlflow.set_tracking_uri(spec.tracking_uri())
    t0 = time.time()
    register(args.metric, args.model_name, args.stage, args.experiment)
    print(f"({(time.time() - t0):.0f}s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
