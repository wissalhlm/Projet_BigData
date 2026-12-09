"""
Test de fumee : Spark sait-il ecrire, relire, modifier et versionner une table Delta dans MinIO ?

    dcb exec spark-batch python scripts/checks/smoke_test_delta_minio.py

La table de test est supprimee a la fin. Code retour 0 = tout est OK.
"""
from __future__ import annotations

import sys

from src.common import config
from src.common.spark_session import get_spark
from scripts.minio.create_buckets import s3_client

TEST_PREFIX = "_smoke_test/delta_check"
TEST_PATH = f"{config.LAKE_ROOT}/{TEST_PREFIX}"


def check(label: str, ok: bool, detail: str = "") -> bool:
    print(f"[{'OK' if ok else 'ECHEC':5}] {label} {detail}")
    return ok


def cleanup() -> None:
    s3 = s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.LAKE_BUCKET, Prefix="_smoke_test/"):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=config.LAKE_BUCKET, Delete={"Objects": keys})


def main() -> int:
    spark = get_spark("smoke-test-delta-minio")
    jvm = spark.sparkContext._jvm
    print(f"Spark {spark.version} | Hadoop {jvm.org.apache.hadoop.util.VersionInfo.getVersion()} "
          f"| endpoint {config.S3_ENDPOINT}")

    results = []
    try:
        # 1. Ecriture (version 0)
        df = spark.createDataFrame(
            [("2024-01-01", "AA", 12.0), ("2024-01-01", "DL", -3.0), ("2024-01-02", "UA", 45.0)],
            "flight_date string, carrier string, arr_delay double",
        )
        df.write.format("delta").mode("overwrite").save(TEST_PATH)
        results.append(check("Ecriture Delta dans MinIO", True, TEST_PATH))

        # 2. Relecture
        n = spark.read.format("delta").load(TEST_PATH).count()
        results.append(check("Relecture", n == 3, f"({n} lignes, 3 attendues)"))

        # 3. Ajout (version 1)
        spark.createDataFrame([("2024-01-03", "WN", 0.0)], df.schema).write.format("delta").mode("append").save(TEST_PATH)
        n = spark.read.format("delta").load(TEST_PATH).count()
        results.append(check("Ajout (append)", n == 4, f"({n} lignes, 4 attendues)"))

        # 4. MERGE (version 2) : l'operation utilisee plus tard pour la reconciliation batch/streaming
        from delta.tables import DeltaTable
        upd = spark.createDataFrame([("2024-01-01", "AA", 20.0)], df.schema)
        (DeltaTable.forPath(spark, TEST_PATH).alias("t")
         .merge(upd.alias("u"), "t.flight_date = u.flight_date AND t.carrier = u.carrier")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        v = (spark.read.format("delta").load(TEST_PATH)
             .filter("carrier = 'AA'").select("arr_delay").first()[0])
        results.append(check("MERGE (mise a jour)", v == 20.0, f"(arr_delay AA = {v}, 20.0 attendu)"))

        # 5. Historique et voyage dans le temps
        hist = spark.sql(f"DESCRIBE HISTORY delta.`{TEST_PATH}`").select("version", "operation").orderBy("version").collect()
        print("      Historique :", [(r.version, r.operation) for r in hist])
        results.append(check("Historique Delta", len(hist) == 3, f"({len(hist)} versions, 3 attendues)"))
        n0 = spark.read.format("delta").option("versionAsOf", 0).load(TEST_PATH).count()
        results.append(check("Time travel version 0", n0 == 3, f"({n0} lignes, 3 attendues)"))
    except Exception as exc:  # on affiche l'erreur complete pour le diagnostic
        results.append(check("Execution", False, f"{type(exc).__name__}: {exc}"))
    finally:
        spark.stop()
        cleanup()
        print("Table de test supprimee.")

    ok = all(results)
    print("\nRESULTAT :", "TOUT EST OK" if ok else "AU MOINS UN ECHEC")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
