"""
ETAPE 5.4 - Controles Great Expectations sur la table Silver.          [FICHE] Membre 1

Valide Silver annee par annee (une session Spark par annee, comme silver_bts.py : les fichiers
temporaires ne s'accumulent pas). Ecrit un rapport lisible :

    docs/quality/gx_silver_report.md     resume (commite dans Git)
    docs/quality/gx_silver_results.json  detail de chaque attente

Usage :
    dcb exec spark-batch python src/quality/validate_silver.py --years 2024
    dcb exec spark-batch python src/quality/validate_silver.py              # 2020 -> 2025
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
from pyspark.sql import functions as F

from src.common import config
from src.common.flight_schema import SCHEMA_VERSION
from src.quality.expectations.silver_suite import build_suite, critical_expectations, monitoring_expectations

BRONZE_PATH = f"{config.BRONZE_ROOT}/bts_flights"
SILVER_PATH = f"{config.SILVER_ROOT}/bts_flights"
QUARANTINE_PATH = f"{config.SILVER_ROOT}/bts_flights_quarantine"
OUT_DIR = Path("docs/quality")


def summarize(result) -> list[dict]:
    rows = []
    for r in result.results:
        cfg = r.expectation_config
        kw = {k: v for k, v in cfg.kwargs.items() if k not in ("batch_id",)}
        res = r.result or {}
        rows.append({
            "expectation": cfg.type,
            "column": kw.get("column", "-"),
            "success": bool(r.success),
            "element_count": res.get("element_count"),
            "unexpected_count": res.get("unexpected_count"),
            "unexpected_percent": res.get("unexpected_percent"),
            "observed_value": res.get("observed_value"),
            "partial_unexpected": [str(v) for v in (res.get("partial_unexpected_list") or [])[:5]],
        })
    return rows


def validate_year(year: int) -> dict:
    from src.common.spark_session import get_spark

    spark = get_spark(f"gx_silver_{year}", {"spark.sql.shuffle.partitions": "16"})
    try:
        n_bronze = spark.read.format("delta").load(BRONZE_PATH).where(F.col("_year") == year).count()
        n_quar = spark.read.format("delta").load(QUARANTINE_PATH).where(F.col("_year") == year).count()
        silver = spark.read.format("delta").load(SILVER_PATH).where(F.col("year") == year)

        context = gx.get_context(mode="ephemeral")
        asset = context.data_sources.add_spark(name="silver").add_dataframe_asset(name=f"bts_flights_{year}")
        batch_def = asset.add_batch_definition_whole_dataframe(f"year_{year}")
        out = {"year": year, "bronze_rows": n_bronze, "quarantine_rows": n_quar}
        for label, exps in (("critique", critical_expectations(n_bronze - n_quar)),
                            ("surveillance", monitoring_expectations())):
            suite = context.suites.add(build_suite(f"silver_{label}_{year}", exps))
            vd = context.validation_definitions.add(
                gx.ValidationDefinition(name=f"silver_{label}_{year}", data=batch_def, suite=suite))
            result = vd.run(batch_parameters={"dataframe": silver},
                            result_format={"result_format": "SUMMARY", "partial_unexpected_count": 5})
            out[label] = {"success": bool(result.success), "details": summarize(result)}
        return out
    finally:
        spark.stop()


def write_report(results: list[dict], started: str) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "gx_silver_results.json").write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")

    lines = ["# Rapport qualite Great Expectations - table Silver des vols", "",
             f"- Execution : {started} UTC | Great Expectations {gx.__version__} | schema {SCHEMA_VERSION}",
             f"- Table : `{SILVER_PATH}`", "",
             "| Annee | Bronze | Quarantaine | Critique | Surveillance | Attentes critiques OK | Attentes surveillance OK |",
             "|---|---|---|---|---|---|---|"]
    for r in results:
        c, s = r["critique"], r["surveillance"]
        lines.append(f"| {r['year']} | {r['bronze_rows']:,} | {r['quarantine_rows']:,} | "
                     f"{'REUSSI' if c['success'] else 'ECHEC'} | {'REUSSI' if s['success'] else 'A EXAMINER'} | "
                     f"{sum(d['success'] for d in c['details'])}/{len(c['details'])} | "
                     f"{sum(d['success'] for d in s['details'])}/{len(s['details'])} |")
    lines += ["", "## Attentes non satisfaites", ""]
    found = False
    for r in results:
        for label in ("critique", "surveillance"):
            for d in r[label]["details"]:
                if not d["success"]:
                    found = True
                    lines.append(f"- {r['year']} [{label}] `{d['expectation']}` ({d['column']}) : "
                                 f"{d['unexpected_count']} valeur(s) inattendue(s), exemples {d['partial_unexpected']}"
                                 f"{'' if d['observed_value'] is None else ', observe ' + str(d['observed_value'])}")
    if not found:
        lines.append("Aucune.")
    lines += ["", "Suite critique : contrat de la table (colonnes, nombre de lignes = Bronze - quarantaine, "
              "flight_id unique, champs obligatoires, formats).",
              "Suite surveillance : valeurs inhabituelles mais reelles (voir docs/data/bts_inventory_findings.md, section 8)."]
    (OUT_DIR / "gx_silver_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    args = ap.parse_args(argv)

    started = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    results, t_start = [], time.time()
    for year in args.years:
        t0 = time.time()
        r = validate_year(year)
        results.append(r)
        c, s = r["critique"], r["surveillance"]
        print(f"[{'OK' if c['success'] else 'ECHEC':5}] {year} | critique {sum(d['success'] for d in c['details'])}"
              f"/{len(c['details'])} | surveillance {sum(d['success'] for d in s['details'])}/{len(s['details'])} "
              f"({time.time() - t0:.0f}s)")
        for label in ("critique", "surveillance"):
            for d in r[label]["details"]:
                if not d["success"]:
                    print(f"        [{label}] {d['expectation']} ({d['column']}) : {d['unexpected_count']} "
                          f"inattendue(s) {d['partial_unexpected']}"
                          f"{'' if d['observed_value'] is None else ' observe=' + str(d['observed_value'])}")
    write_report(results, started)
    all_ok = all(r["critique"]["success"] for r in results)
    print(f"\nRapport : {OUT_DIR / 'gx_silver_report.md'}")
    print(f"RESULTAT : suite critique {'REUSSIE' if all_ok else 'EN ECHEC'} sur {len(results)} annee(s) "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    return 0 if all_ok else 2


if __name__ == "__main__":
    sys.exit(main())
