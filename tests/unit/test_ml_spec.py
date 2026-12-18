"""Tests unitaires du module ML (M3) : spec features/cible + metriques."""
import pytest

from src.common.flight_schema import FEATURE_CANDIDATES, POST_DEPARTURE_FIELDS, TARGET
from src.ml import spec
from src.ml.features import build_features as bf
from src.ml import run_ml


def test_features_sont_des_candidates_connues_avant_depart():
    brutes = set(bf.FEATURE_COLUMNS) - set(bf.DERIVED_FEATURES)
    assert brutes <= set(FEATURE_CANDIDATES), brutes - set(FEATURE_CANDIDATES)
    assert not (brutes & set(POST_DEPARTURE_FIELDS))
    assert TARGET not in bf.FEATURE_COLUMNS
    # les derivees viennent des heures prevues (connues avant le depart)
    assert set(bf.DERIVED_FEATURES) == {"dep_hour", "arr_hour"}


def test_cible_et_decoupage_chronologique():
    assert spec.TARGET == TARGET == "arr_del15"
    assert spec.TRAIN_YEARS == [2022, 2023, 2024]
    assert spec.TEST_YEAR == 2025
    assert spec.ML_YEARS == [2022, 2023, 2024, 2025]


def test_run_ml_ordonne_et_transmet_les_options():
    cmds = dict(run_ml.build_commands(
        ["predict", "features", "train"], years=[2026], sample_fraction=0.1,
        models=["gbt"], select_by="auc", metric="auc", predict_year=2026, skip_pg=True))
    assert list(cmds) == ["features", "train", "predict"]
    assert "--years" in cmds["features"] and "2026" in cmds["features"]
    assert "--sample-fraction" in cmds["train"] and "0.1" in cmds["train"]
    assert cmds["train"][-2:] == ["--select-by", "auc"]
    assert cmds["predict"][-3:] == ["--year", "2026", "--skip-pg"]


def test_run_ml_etape_inconnue_refusee():
    with pytest.raises(ValueError):
        run_ml.build_commands(["features", "eval"], None)


def test_run_ml_dry_run_ne_lance_rien(capsys):
    assert run_ml.main(["--steps", "train", "--dry-run"]) == 0
    assert "[PLAN ] train" in capsys.readouterr().out


# --- tests avec Spark (session locale, sans MinIO) -------------------------

def _petit_df(spark):
    from pyspark.sql import Row
    rows = [
        Row(flight_id=f"f{i}", flight_date="2025-01-0%d" % (i % 9 + 1), year=2025,
            carrier_code="DL", origin="JFK", dest="LAX", dep_time_block="0800-0859",
            arr_time_block="1100-1159", month=1, day_of_month=5, day_of_week=1,
            distance_miles=2475.0, distance_group=10, crs_elapsed_time_min=370.0,
            flight_number=100 + i, carrier_dot_id=1, dep_hour=8, arr_hour=11,
            arr_del15=1 if i % 4 == 0 else 0, crs_dep_time="0856", crs_arr_time="1156")
        for i in range(1, 41)
    ]
    return spark.createDataFrame(rows)


def test_heures_derivees_2400_et_hhmm(spark):
    from pyspark.sql import functions as F
    df = spark.createDataFrame(
        [("0856", "2400"), ("0000", "2359"), ("1230", "1430")],
        ["crs_dep_time", "crs_arr_time"])
    out = bf.add_derived_columns(df).collect()
    assert [(r["dep_hour"], r["arr_hour"]) for r in out] == [(8, 0), (0, 23), (12, 14)]


def test_pipeline_s_applique_et_proba_extracted(spark):
    """Le Pipeline MLlib (indexeurs + assembleur + modele) doit produire une
    colonne 'probability' exploitable (verifie l'extraction prob_1)."""
    from pyspark.ml.classification import LogisticRegression
    from src.ml.evaluation.evaluate_model import add_prediction_columns, compute_metrics

    df = _petit_df(spark)
    pipe = bf.feature_pipeline(LogisticRegression(
        featuresCol="features", labelCol=spec.TARGET, maxIter=5))
    model = pipe.fit(df)
    pred = add_prediction_columns(model.transform(df))
    row = pred.select("prediction", "prob_1", spec.TARGET).first()
    assert row["prob_1"] is not None and 0.0 <= row["prob_1"] <= 1.0
    metrics = compute_metrics(pred)
    assert metrics["n"] == 40 and metrics["tp"] + metrics["fp"] + metrics["fn"] + metrics["tn"] == 40
    assert 0.0 <= metrics["auc"] <= 1.0
