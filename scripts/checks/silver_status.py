"""
Etat de la couche Silver, mois par mois, par rapport au Bronze. Ne modifie rien.

Seuls les mois VALIDES (commit Delta termine) sont comptes : un mois interrompu en cours
d'ecriture n'apparait pas, meme si des fichiers sont visibles dans la console MinIO.

    dcb exec spark-batch python scripts/checks/silver_status.py
"""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from src.common import config
from src.common.spark_session import get_spark


def counts(spark, path: str, ycol: str, mcol: str) -> dict:
    try:
        df = spark.read.format("delta").load(path)
    except Exception:  # table pas encore creee
        return {}
    return {(r[ycol], r[mcol]): r["n"] for r in df.groupBy(ycol, mcol).agg(F.count(F.lit(1)).alias("n")).collect()}


def main() -> int:
    spark = get_spark("silver_status")
    try:
        bronze = counts(spark, f"{config.BRONZE_ROOT}/bts_flights", "_year", "_month")
        silver = counts(spark, f"{config.SILVER_ROOT}/bts_flights", "year", "month")
        quar = counts(spark, f"{config.SILVER_ROOT}/bts_flights_quarantine", "_year", "_month")
    finally:
        spark.stop()

    done, todo, bad = [], [], []
    for (y, m), nb in sorted(bronze.items()):
        ns, nq = silver.get((y, m), 0), quar.get((y, m), 0)
        if ns == 0 and nq == 0:
            todo.append((y, m))
        elif ns + nq == nb:
            done.append((y, m))
        else:
            bad.append((y, m, nb, ns, nq))

    print(f"\nMois termines : {len(done)} / {len(bronze)}")
    print(f"Lignes Silver : {sum(silver.values()):,} | quarantaine : {sum(quar.values()):,}")
    for y in sorted({y for y, _ in bronze}):
        d = [m for yy, m in done if yy == y]
        t = [m for yy, m in todo if yy == y]
        print(f"  {y} : termines {d if d else '-'} | a faire {t if t else '-'}")
    for y, m, nb, ns, nq in bad:
        print(f"  ECART {y}-{m:02d} : Bronze {nb:,} != Silver {ns:,} + quarantaine {nq:,}")
    if todo:
        years = sorted({y for y, _ in todo})
        print("\nA relancer :", " ".join(str(y) for y in years))
    return 0 if not bad else 2


if __name__ == "__main__":
    sys.exit(main())
