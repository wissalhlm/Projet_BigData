"""
Verification du module de nettoyage (5.2) sur le Bronze reel, SANS rien ecrire.

    dcb exec spark-batch python scripts/checks/check_cleaning_month.py --years 2024 --months 1
    dcb exec spark-batch python scripts/checks/check_cleaning_month.py                 # 6 ans

Traite une annee a la fois (un vol ne peut etre en double qu'a la meme date, donc dans la meme
annee : le controle des doublons reste complet). Affiche par annee : lignes Bronze, Silver,
quarantaine ; puis le total des raisons de rejet et des avertissements.
"""
from __future__ import annotations

import argparse
import sys
import time
from collections import Counter

from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.common import cleaning as cl
from src.common import config
from src.common.spark_session import get_spark


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", type=int, nargs="+", default=list(range(2020, 2026)))
    ap.add_argument("--months", type=int, nargs="+", default=list(range(1, 13)))
    args = ap.parse_args(argv)

    spark = get_spark("check_cleaning")
    rejects, warns = Counter(), Counter()
    totals = Counter()
    t_start = time.time()
    try:
        bronze_all = spark.read.format("delta").load(f"{config.BRONZE_ROOT}/bts_flights")
        for year in args.years:
            t0 = time.time()
            bronze = bronze_all.where((F.col("_year") == year) & F.col("_month").isin(args.months))
            df = (cl.add_duplicate_flag(cl.add_validation(cl.to_silver_columns(bronze, config.PSEUDO_KEY)))
                  .select("_reject_reasons", "_warn_reasons")
                  .persist(StorageLevel.DISK_ONLY))
            row = df.agg(F.count(F.lit(1)).alias("n"),
                         F.sum(F.when(F.size("_reject_reasons") == 0, 1).otherwise(0)).alias("ok")).first()
            n, ok = row["n"], row["ok"] or 0
            for col, counter in (("_reject_reasons", rejects), ("_warn_reasons", warns)):
                for r in cl.reason_counts(df, col).collect():
                    counter[r["reason"]] += r["count"]
            df.unpersist()
            totals.update(bronze=n, silver=ok, quarantine=n - ok)
            print(f"[{year}] Bronze : {n:,} | Silver : {ok:,} | quarantaine : {n - ok:,} ({time.time() - t0:.0f}s)")
    finally:
        spark.stop()

    ok = totals["bronze"] == totals["silver"] + totals["quarantine"]
    print(f"\nTOTAL | Bronze : {totals['bronze']:,} | Silver : {totals['silver']:,} | "
          f"quarantaine : {totals['quarantine']:,} | controle : {'OK' if ok else 'ECART'} "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    print("\nRaisons de rejet (-> quarantaine) :", "aucune" if not rejects else "")
    for reason, c in sorted(rejects.items()):
        print(f"  {reason:35s} {c:>10,}")
    print("Avertissements (restent en Silver) :", "aucun" if not warns else "")
    for reason, c in sorted(warns.items()):
        print(f"  {reason:35s} {c:>10,}")
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
