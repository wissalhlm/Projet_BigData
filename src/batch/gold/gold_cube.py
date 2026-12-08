"""
ETAPE 6.2 - Cube analytique GOLD avec Spark SQL.                          [FICHE] Membre 1

Fiche : "Spark SQL construit le cube (compagnie, aeroport, trajet, periode)" ; "Gold contient aussi le cube".

Tables Delta ecrites dans s3a://flightdelay-lake/gold/ (reconstruites entierement a chaque lancement) :

  flight_performance_cube  annee x mois x compagnie x origine x destination   comptes et sommes ADDITIFS
  performance_company      compagnie x mois                                    + taux, mediane, p90
  performance_airport      aeroport x mois x role (depart / arrivee)           + taux, medianes
  performance_route        trajet origine -> destination x mois                + taux, mediane
  performance_period       annee x mois x jour de semaine x tranche horaire    + taux, mediane

Definitions (validees en 6.1) :
  vol en retard     = arr_del15 = 1 (retard a l'arrivee >= 15 min, fiche)
  taux de retard    = vols en retard / vols arrives dont le statut d'arrivee est connu
  taux d'annulation = vols annules / vols programmes
  retards moyens et medians : calcules sur les vols arrives

Controle : pour chaque table, total des vols = total Silver.

    dcb exec spark-batch python src/batch/gold/gold_cube.py
"""
from __future__ import annotations

import sys
import time

from src.common import config

SILVER_PATH = f"{config.SILVER_ROOT}/bts_flights"
GOLD = {name: f"{config.GOLD_ROOT}/{name}" for name in (
    "flight_performance_cube", "performance_company", "performance_airport",
    "performance_route", "performance_period")}

# --- mesures additives (reutilisees dans toutes les requetes) ------------------------------
MEASURES = """
    COUNT(*)                                                         AS flights,
    SUM(cancelled)                                                   AS cancelled_flights,
    SUM(diverted)                                                    AS diverted_flights,
    SUM(CASE WHEN cancelled = 0 AND diverted = 0 THEN 1 ELSE 0 END)  AS arrived_flights,
    COUNT(arr_del15)                                                 AS flights_with_arr_status,
    SUM(COALESCE(arr_del15, 0))                                      AS delayed15_flights,
    COUNT(dep_del15)                                                 AS flights_with_dep_status,
    SUM(COALESCE(dep_del15, 0))                                      AS dep_delayed15_flights,
    SUM(arr_delay_min)                                               AS sum_arr_delay_min,
    COUNT(arr_delay_min)                                             AS n_arr_delay,
    SUM(dep_delay_min)                                               AS sum_dep_delay_min,
    COUNT(dep_delay_min)                                             AS n_dep_delay,
    SUM(carrier_delay_min)                                           AS carrier_delay_min,
    SUM(weather_delay_min)                                           AS weather_delay_min,
    SUM(nas_delay_min)                                               AS nas_delay_min,
    SUM(security_delay_min)                                          AS security_delay_min,
    SUM(late_aircraft_delay_min)                                     AS late_aircraft_delay_min,
    SUM(CASE WHEN cancellation_code = 'A' THEN 1 ELSE 0 END)         AS cancelled_carrier,
    SUM(CASE WHEN cancellation_code = 'B' THEN 1 ELSE 0 END)         AS cancelled_weather,
    SUM(CASE WHEN cancellation_code = 'C' THEN 1 ELSE 0 END)         AS cancelled_nas,
    SUM(CASE WHEN cancellation_code = 'D' THEN 1 ELSE 0 END)         AS cancelled_security,
    SUM(distance_miles)                                              AS sum_distance_miles
"""

# --- indicateurs (taux, moyennes, medianes) pour les tables par axe -------------------------
def rates(arr_col: str = "arr_delay_min", dep_col: str = "dep_delay_min") -> str:
    return f"""
    ROUND(SUM(COALESCE(arr_del15, 0)) / NULLIF(COUNT(arr_del15), 0), 4)            AS delay_rate,
    ROUND(SUM(COALESCE(dep_del15, 0)) / NULLIF(COUNT(dep_del15), 0), 4)            AS dep_delay_rate,
    ROUND(SUM(cancelled) / COUNT(*), 4)                                            AS cancellation_rate,
    ROUND(SUM(diverted) / COUNT(*), 4)                                             AS diversion_rate,
    ROUND(AVG({arr_col}), 2)                                                       AS avg_arr_delay_min,
    ROUND(AVG({dep_col}), 2)                                                       AS avg_dep_delay_min,
    PERCENTILE_APPROX({arr_col}, 0.5)                                              AS median_arr_delay_min,
    PERCENTILE_APPROX({arr_col}, 0.9)                                              AS p90_arr_delay_min,
    ROUND(AVG(distance_miles), 1)                                                  AS avg_distance_miles
"""


SQL = {
    "flight_performance_cube": f"""
        SELECT year, month, carrier_code, origin, dest,
               MAX(origin_city) AS origin_city, MAX(origin_state) AS origin_state,
               MAX(dest_city)   AS dest_city,   MAX(dest_state)   AS dest_state,
               {MEASURES}
        FROM silver
        GROUP BY year, month, carrier_code, origin, dest
    """,
    "performance_company": f"""
        SELECT year, month, carrier_code, {MEASURES}, {rates()}
        FROM silver
        GROUP BY year, month, carrier_code
    """,
    "performance_airport": f"""
        SELECT year, month, origin AS airport, MAX(origin_city) AS airport_city, MAX(origin_state) AS airport_state,
               'depart' AS role, {MEASURES}, {rates()}
        FROM silver GROUP BY year, month, origin
        UNION ALL
        SELECT year, month, dest AS airport, MAX(dest_city), MAX(dest_state),
               'arrivee' AS role, {MEASURES}, {rates()}
        FROM silver GROUP BY year, month, dest
    """,
    "performance_route": f"""
        SELECT year, month, origin, dest, CONCAT(origin, '-', dest) AS route,
               MAX(origin_city) AS origin_city, MAX(dest_city) AS dest_city, {MEASURES}, {rates()}
        FROM silver
        GROUP BY year, month, origin, dest
    """,
    "performance_period": f"""
        SELECT year, month, day_of_week, dep_time_block, {MEASURES}, {rates()}
        FROM silver
        GROUP BY year, month, day_of_week, dep_time_block
    """,
}


def main() -> int:
    from pyspark.sql import functions as F

    from src.common.spark_session import get_spark

    spark = get_spark("gold_cube", {"spark.sql.shuffle.partitions": "16"})
    t_start, checks = time.time(), []
    try:
        silver_df = spark.read.format("delta").load(SILVER_PATH)
        silver_df.createOrReplaceTempView("silver")
        silver_version = spark.sql(f"DESCRIBE HISTORY delta.`{SILVER_PATH}` LIMIT 1").first()["version"]
        n_silver = silver_df.count()
        print(f"Silver : {n_silver:,} vols (version Delta {silver_version})")

        for name, sql in SQL.items():
            t0 = time.time()
            df = spark.sql(sql).withColumn("_gold_ts", F.current_timestamp())
            (df.coalesce(1).write.format("delta").mode("overwrite")
             .option("overwriteSchema", "true")
             .option("userMetadata", f"gold_cube table={name} silver_version={silver_version}")
             .save(GOLD[name]))
            g = spark.read.format("delta").load(GOLD[name])
            rows = g.count()
            if name == "performance_airport":
                per_role = {r["role"]: r["f"] for r in g.groupBy("role").agg(F.sum("flights").alias("f")).collect()}
                ok = all(v == n_silver for v in per_role.values()) and len(per_role) == 2
                total = per_role
            else:
                total = g.agg(F.sum("flights")).first()[0]
                ok = total == n_silver
            checks.append(ok)
            print(f"[{'OK' if ok else 'ECART':5}] {name:25s} lignes={rows:>9,}  total vols={total}  ({time.time() - t0:.0f}s)")
    finally:
        spark.stop()

    all_ok = all(checks)
    print(f"\nRESULTAT : {'TOUT EST OK' if all_ok else 'ECART DETECTE'} | {len(checks)} tables Gold "
          f"| duree : {(time.time() - t_start) / 60:.1f} min")
    return 0 if all_ok else 2


if __name__ == "__main__":
    sys.exit(main())
