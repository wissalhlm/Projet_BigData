"""Features ML : table gold/ml_features + Pipeline Spark MLlib.             [M3 - Wissal]

Lit la Silver (lecture seule), conserve uniquement les vols dont la cible
arr_del15 est renseignee (annules/deroutes exclus : cible vide), ajoute les
features derivees et ecrit une table Delta oriente colonnes brutes :

    s3a://flightdelay-lake/gold/ml_features   (partitionnee par year)

Le Pipeline MLlib (indexation categorielle + assembleur) est defini ici aussi :
il est ajuste sur l'entrainement 2022-2024 puis sauvegarde avec le modele dans
MLflow, ce qui evite toute fuite vers 2025.

Features retenues (toutes connues AVANT le depart, cf. flight_schema.py) :
  numeriques    : month, day_of_month, day_of_week, distance_miles, distance_group,
                  crs_elapsed_time_min, flight_number, carrier_dot_id, dep_hour, arr_hour
  categoriels   : carrier_code, origin, dest, dep_time_block, arr_time_block

Ecarts par rapport aux 25 candidates (decisions M3, a valider en equipe) :
  - flight_date, year        : cles de decoupage temporel, pas des features ;
  - quarter                  : redondant avec month ;
  - crs_dep_time, crs_arr_time : remplaces par dep_hour / arr_hour (+ time blocks) ;
  - origin/dest city+state   : redondants avec les codes IATA (et villes avec format
                               « New York, NY » bruite) ;
  - tail_number_hash         : cardinalite trop elevee (~milliers d'appareils) ->
                               vecteur épars enorme pour le GBT ; a reconsiderer
                               via un encodage cible si besoin.

    dcb exec spark-batch python -m src.ml.features.build_features                 # 2022-2025
    dcb exec spark-batch python -m src.ml.features.build_features --years 2026    # ajouter une annee
"""
from __future__ import annotations

import argparse
import sys
import time

from src.common import config
from src.ml import spec

SILVER_PATH = f"{config.SILVER_ROOT}/bts_flights"

# --- features (noms de colonnes de gold/ml_features) -------------------------
NUMERIC_FEATURES = [
    "month", "day_of_month", "day_of_week",
    "distance_miles", "distance_group",
    "crs_elapsed_time_min",          # rare null -> Imputer dans le Pipeline
    "flight_number", "carrier_dot_id",
    "dep_hour", "arr_hour",          # derives de crs_dep_time / crs_arr_time
]
CATEGORICAL_FEATURES = [
    "carrier_code", "origin", "dest", "dep_time_block", "arr_time_block",
]
# features creees par add_derived_columns (absentes de Silver)
DERIVED_FEATURES = ["dep_hour", "arr_hour"]
FEATURE_COLUMNS = NUMERIC_FEATURES + CATEGORICAL_FEATURES

# colonnes transportees dans gold/ml_features (identifiants + features + cible)
# NB : les colonnes 'year' et 'month' servent a la fois de partition/cle et de feature.
CARRY_COLUMNS = [
    "flight_id", "flight_date", "year",
    "carrier_code", "origin", "dest", "dep_time_block", "arr_time_block",
    "month", "day_of_month", "day_of_week",
    "distance_miles", "distance_group", "crs_elapsed_time_min",
    "flight_number", "carrier_dot_id", "dep_hour", "arr_hour",
    spec.TARGET,
]


def hhmm_hour(col_name: str):
    """Heure (0-23) extraite d'une colonne hhmm texte ; '2400' (minuit, fin de
    journee) est ramene a 0 comme '0000' : meme instant d'horloge."""
    from pyspark.sql import functions as F
    hh = F.regexp_extract(F.col(col_name), r"^([0-9]{2})", 1).cast("int")
    return F.when(hh == 24, F.lit(0)).otherwise(hh % 24)


def add_derived_columns(df):
    """Ajoute dep_hour / arr_hour (features derivees, connues avant le depart)."""
    return df.withColumn("dep_hour", hhmm_hour("crs_dep_time")) \
             .withColumn("arr_hour", hhmm_hour("crs_arr_time"))


def labeled_flights(df):
    """Uniquement les vols dont la cible est renseignee (hors annules/deroutes
    et les 5 trous BTS sans retard enregistre - guide section 6)."""
    from pyspark.sql import functions as F
    return df.where(F.col(spec.TARGET).isNotNull())


def build_feature_frame(spark, silver_path: str = SILVER_PATH,
                        years: list[int] | None = None):
    df = spark.read.format("delta").load(silver_path)
    if years:
        df = df.where(f"year IN ({', '.join(map(str, years))})")
    df = add_derived_columns(df)
    df = labeled_flights(df)
    # dedoublonnage defensif : une ligne = un vol
    return df.select(*CARRY_COLUMNS).dropDuplicates(["flight_id"])


def feature_pipeline(estimator):
    """Pipeline MLlib : indexeurs categoriels -> imputation -> assembleur -> modele.

    Tout est ajuste sur l'entrainement uniquement (fit sur train) : aucun
    encodage n'est appris sur 2025 (guide, piege n°5).
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler

    indexers = [
        StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
        for c in CATEGORICAL_FEATURES
    ]
    imputer = Imputer(inputCols=["crs_elapsed_time_min"], outputCols=["crs_elapsed_time_min"],
                      strategy="mean")
    assembler = VectorAssembler(
        inputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES] + NUMERIC_FEATURES,
        outputCol="features")
    return Pipeline(stages=[*indexers, imputer, assembler, estimator])


def write_features(df, out_path: str = spec.FEATURES_TABLE,
                   years: list[int] | None = None) -> int:
    """Ecrit gold/ml_features (Delta, partition annee). Remplacement par
    partition : seules les annees demandees sont recrites."""
    if years:
        df = df.where(f"year IN ({', '.join(map(str, years))})")
        predicate = f"year IN ({', '.join(map(str, years))})"
    else:
        predicate = None
    n = df.count()
    writer = (df.write.format("delta").mode("overwrite").partitionBy("year")
              .option("overwriteSchema", "true"))
    if predicate:
        writer = writer.option("replaceWhere", predicate)
    writer.save(out_path)
    return n


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--silver-path", default=SILVER_PATH)
    ap.add_argument("--out", default=spec.FEATURES_TABLE)
    ap.add_argument("--years", type=int, nargs="+", default=spec.ML_YEARS,
                    help="annees a (re)construire dans gold/ml_features")
    args = ap.parse_args(argv)

    from src.common.spark_session import get_spark
    spark = get_spark("ml_features")
    t0 = time.time()
    try:
        df = build_feature_frame(spark, args.silver_path, args.years)
        n = write_features(df, args.out, args.years)
        print(f"[OK] gold/ml_features : {n:,} vols ({(time.time() - t0) / 60:.1f} min) "
              f"-> {args.out} (annees {args.years})")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
