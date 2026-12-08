from pyspark.sql import functions as F
from src.common import config
from src.common.spark_session import get_spark
spark = get_spark("check_gold")
c = spark.read.format("delta").load(f"{config.GOLD_ROOT}/performance_company")
j = c.where("year = 2024 AND month = 1")
t = j.agg(F.sum("delayed15_flights").alias("d"), F.sum("flights_with_arr_status").alias("n"),
          F.sum("sum_arr_delay_min").alias("s"), F.sum("n_arr_delay").alias("k"),
          F.sum("cancelled_flights").alias("ca"), F.sum("cancelled_carrier").alias("A"),
          F.sum("cancelled_weather").alias("B"), F.sum("cancelled_nas").alias("C")).first()
def ok(label, got, exp, tol):
    print(f"[{'OK' if abs(got - exp) <= tol else 'ECART':5}] {label:38s} obtenu={got}  attendu={exp}")
ok("Taux de retard 2024-01", round(t.d / t.n, 4), 0.2406, 0.0001)
ok("Retard moyen arrivee 2024-01 (min)", round(t.s / t.k, 2), 10.35, 0.01)
ok("Annulations 2024-01", t.ca, 20389, 0)
ok("Annulations code A", t.A, 7736, 0); ok("Annulations code B", t.B, 12085, 0); ok("Annulations code C", t.C, 568, 0)
rates = {r.carrier_code: r.delay_rate for r in j.collect()}
for cc, exp in {"AA": 0.2937, "DL": 0.1890, "WN": 0.2357, "YX": 0.1703}.items():
    ok(f"Taux de retard {cc} 2024-01", rates[cc], exp, 0.0001)
y = c.groupBy("year").agg((F.sum("cancelled_flights") / F.sum("flights")).alias("r")).collect()
inv = {2020: 0.0599, 2021: 0.0172, 2022: 0.0269, 2023: 0.0128, 2024: 0.0136, 2025: 0.0147}
for r in sorted(y):
    ok(f"Taux d'annulation {r.year}", round(r.r, 4), inv[r.year], 0.0001)
spark.stop()
