"""Genere l'export Superset « Prediction des retards » (M3 - Wissal).

Produit dashboards/superset/prediction_des_retards.zip, au meme format que
l'export de Samia (performance_des_vols.zip) : base « FlightDelay Gold »
reutilisee (meme UUID), dataset gold_predictions, 8 charts, 1 dashboard.

La table PostgreSQL public.gold_predictions est produite par
src/ml/prediction/predict.py (export JDBC de gold/predictions).

Usage :
    python scripts/superset/build_predictions_dashboard.py
puis dans Superset : Dashboards -> Importer -> prediction_des_retards.zip
(et saisir le mot de passe PostgreSQL comme pour le dashboard batch).

Necessite : pip install pyyaml
"""
from __future__ import annotations

import json
import shutil
import sys
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
OUT_ZIP = ROOT / "dashboards" / "superset" / "prediction_des_retards.zip"

# --- identifiants stables (meme base que l'export batch) ---------------------
DB_UUID = "95d0d508-d3da-4a50-9942-0a6a6c57f65c"          # FlightDelay Gold
DATASET_UUID = str(uuid.uuid5(uuid.NAMESPACE_URL, "flightdelay/gold_predictions"))
DASHBOARD_UUID = str(uuid.uuid5(uuid.NAMESPACE_URL, "flightdelay/dashboard_prediction"))
NAMESPACE = uuid.NAMESPACE_URL


def uid(*parts: str) -> str:
    return str(uuid.uuid5(NAMESPACE, "/".join(parts)))


# --- dataset gold_predictions -------------------------------------------------
COLUMNS = [
    ("flight_id", "TEXT", False), ("flight_date", "DATE", True),
    ("year", "INTEGER", False), ("month", "INTEGER", False),
    ("day_of_week", "INTEGER", False), ("carrier_code", "TEXT", False),
    ("origin", "TEXT", False), ("dest", "TEXT", False),
    ("dep_time_block", "TEXT", False), ("arr_del15", "INTEGER", False),
    ("prediction", "INTEGER", False), ("prob_1", "DOUBLE PRECISION", False),
    ("predicted_at", "TIMESTAMP WITHOUT TIME ZONE", True),
]

METRICS = [
    ("nb_predictions", "Predictions", "count", "COUNT(*)"),
    ("nb_retards_predits", "Vols à risque prédits", None, "SUM(prediction)"),
    ("taux_retard_pred", "Taux de retard prédit", None, "AVG(prediction::float)"),
    ("taux_retard_reel", "Taux de retard réel", None, "AVG(arr_del15::float)"),
    ("exactitude_modele", "Exactitude du modèle", None,
     "AVG(CASE WHEN prediction = arr_del15 THEN 1.0 ELSE 0.0 END)"),
    ("rappel_modele", "Rappel du modèle", None,
     "SUM(CASE WHEN prediction = 1 AND arr_del15 = 1 THEN 1 ELSE 0 END)::float"
     " / NULLIF(SUM(arr_del15), 0)"),
    ("precision_modele", "Précision du modèle", None,
     "SUM(CASE WHEN prediction = 1 AND arr_del15 = 1 THEN 1 ELSE 0 END)::float"
     " / NULLIF(SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END), 0)"),
    ("risque_moyen", "Score de risque moyen", None, "AVG(prob_1)"),
]


def dataset_yaml() -> dict:
    return {
        "table_name": "gold_predictions",
        "main_dttm_col": "flight_date",
        "currency_code_column": None,
        "description": "Predictions du modele Spark MLlib (retard a l'arrivee >= 15 min) - M3",
        "default_endpoint": None, "offset": 0, "cache_timeout": None,
        "catalog": "flightdelay", "schema": "public", "sql": "",
        "params": None, "template_params": None, "filter_select_enabled": True,
        "fetch_values_predicate": None, "extra": None, "normalize_columns": False,
        "always_filter_main_dttm": False, "folders": None,
        "uuid": DATASET_UUID,
        "metrics": [
            {"metric_name": n, "verbose_name": v, "metric_type": t,
             "expression": e, "description": None, "d3format": None,
             "currency": None, "extra": {}, "warning_text": None}
            for n, v, t, e in METRICS
        ],
        "columns": [
            {"column_name": n, "verbose_name": None, "is_dttm": d, "is_active": True,
             "type": t, "advanced_data_type": None, "groupby": True,
             "filterable": True, "expression": "", "description": None,
             "python_date_format": None, "datetime_format": None, "extra": {}}
            for n, t, d in COLUMNS
        ],
        "version": "1.0.0",
        "database_uuid": DB_UUID,
    }


# --- charts -------------------------------------------------------------------
TEMPORAL_FILTER = {
    "clause": "WHERE", "subject": "flight_date", "operator": "TEMPORAL_RANGE",
    "comparator": "No filter", "expressionType": "SIMPLE",
}

MATRIXIFY = {
    "matrixify_enable": False, "matrixify_mode_columns": "disabled",
    "matrixify_dimension_selection_mode_columns": "members",
    "matrixify_dimension_columns": {"dimension": "", "values": []},
    "matrixify_topn_value_columns": 10, "matrixify_all_sort_by_columns": "a_to_z",
    "matrixify_topn_order_columns": True, "matrixify_show_column_headers": True,
    "matrixify_fit_columns_dynamically": True, "matrixify_mode_rows": "disabled",
    "matrixify_dimension_selection_mode_rows": "members",
    "matrixify_dimension_rows": {"dimension": "", "values": []},
    "matrixify_topn_value_rows": 10, "matrixify_all_sort_by_rows": "a_to_z",
    "matrixify_topn_order_rows": True, "matrixify_show_row_labels": True,
    "matrixify_row_height": 300, "matrixify_charts_per_row": 4,
    "matrixify_cell_title_template": "",
}


def kpi_params(metric: str, fmt: str, title: str | None = None) -> dict:
    p = dict(MATRIXIFY)
    p.update({
        "datasource": "1__table", "viz_type": "big_number_total",
        "metric": metric,
        "adhoc_filters": [dict(TEMPORAL_FILTER, sqlExpression=None, isExtra=False,
                               isNew=False, datasourceWarning=False,
                               filterOptionName=uid("filter", title or metric))],
        "header_font_size": 0.4, "subtitle_font_size": 0.15,
        "show_metric_name": False, "metric_name_font_size": 0.15,
        "y_axis_format": fmt, "time_format": "smart_date",
        "force_timestamp_formatting": False, "conditional_formatting": [],
        "extra_form_data": {}, "dashboards": [1],
    })
    return p


def line_params(metrics: list[str], x_axis: str = "flight_date",
                grain: str = "P1M") -> dict:
    p = dict(MATRIXIFY)
    p.update({
        "datasource": "1__table", "viz_type": "echarts_timeseries_line",
        "x_axis": x_axis, "time_grain_sqla": grain, "xAxisForceCategorical": False,
        "x_axis_sort_asc": True, "metrics": metrics, "groupby": [],
        "adhoc_filters": [dict(TEMPORAL_FILTER, sqlExpression=None, isExtra=False,
                               isNew=False, datasourceWarning=False,
                               filterOptionName=uid("filter", "line"))],
        "group_others_when_limit_reached": False, "order_desc": True,
        "row_limit": 10000, "truncate_metric": True, "show_empty_columns": True,
        "comparison_type": "values", "annotation_layers": [],
        "forecastEnabled": False, "forecastPeriods": 10, "forecastInterval": 0.8,
        "x_axis_title": "", "x_axis_title_margin": 0, "y_axis_title": "",
        "y_axis_title_margin": 0, "y_axis_title_position": "Left",
        "sort_series_type": "sum", "sort_series_ascending": False,
        "color_scheme": "supersetColors", "time_shift_color": True,
        "show_value": False, "only_total": True, "percentage_threshold": 0,
        "area": False, "opacity": 0.2, "markerEnabled": False, "markerSize": 6,
        "zoomable": False, "minorTicks": False, "show_legend": True,
        "legendType": "scroll", "legendOrientation": "top",
        "x_axis_time_format": "smart_date", "x_axis_number_format": "~g",
        "xAxisLabelRotation": 0, "xAxisLabelInterval": "auto",
        "force_max_interval": False, "rich_tooltip": True,
        "showTooltipTotal": True, "showTooltipPercentage": False,
        "tooltipSortByMetric": False, "tooltipTimeFormat": "smart_date",
        "y_axis_format": ",.1%", "logAxis": False, "minorSplitLine": False,
        "truncateXAxis": True, "truncateYAxis": False,
        "y_axis_bounds": [None, None], "echart_options": "{}",
        "extra_form_data": {}, "dashboards": [1],
    })
    return p


def bar_params(x_axis: str, metrics: list[str], sort_metric: str | None = None,
               row_limit: int = 10000, groupby: list[str] | None = None) -> dict:
    p = dict(MATRIXIFY)
    p.update({
        "datasource": "1__table", "viz_type": "echarts_timeseries_bar",
        "x_axis": x_axis, "time_grain_sqla": "P1D",
        "xAxisForceCategorical": False,
        "x_axis_sort": sort_metric or metrics[0], "x_axis_sort_asc": False,
        "metrics": metrics, "groupby": groupby or [],
        "adhoc_filters": [dict(TEMPORAL_FILTER, clause="WHERE",
                               filterOptionName=uid("filter", "bar", x_axis))],
        "group_others_when_limit_reached": False, "order_desc": True,
        "row_limit": row_limit, "truncate_metric": True, "show_empty_columns": True,
        "comparison_type": "values", "annotation_layers": [],
        "forecastEnabled": False, "forecastPeriods": 10, "forecastInterval": 0.8,
        "orientation": "vertical", "x_axis_title": "", "x_axis_title_margin": 0,
        "y_axis_title": "", "y_axis_title_margin": 15,
        "y_axis_title_position": "Left", "sort_series_type": "sum",
        "sort_series_ascending": False, "color_scheme": "supersetColors",
        "time_shift_color": True, "show_value": False, "only_total": True,
        "percentage_threshold": 0, "color_by_primary_axis": False,
        "minorTicks": False, "zoomable": False, "show_legend": True,
        "legendType": "scroll", "legendOrientation": "top",
        "x_axis_time_format": "smart_date", "x_axis_number_format": "~g",
        "xAxisLabelRotation": 0, "xAxisLabelInterval": "auto",
        "y_axis_format": ",.1%", "logAxis": False, "minorSplitLine": False,
        "truncateYAxis": False, "y_axis_bounds": [None, None],
        "truncateXAxis": True, "force_max_interval": False, "rich_tooltip": True,
        "showTooltipTotal": True, "showTooltipPercentage": False,
        "tooltipSortByMetric": False, "tooltipTimeFormat": "smart_date",
        "echart_options": "{}", "extra_form_data": {}, "dashboards": [1],
    })
    return p


# (nom, viz, params, largeur)
CHARTS = [
    ("KPI - Vols à risque prédits", "big_number_total",
     kpi_params("nb_retards_predits", ",.0f", "kpi_risk"), 3),
    ("KPI - Taux de retard prédit", "big_number_total",
     kpi_params("taux_retard_pred", ",.1%", "kpi_rate"), 3),
    ("KPI - Exactitude du modèle", "big_number_total",
     kpi_params("exactitude_modele", ",.1%", "kpi_acc"), 3),
    ("KPI - Rappel du modèle", "big_number_total",
     kpi_params("rappel_modele", ",.1%", "kpi_rec"), 3),
    ("Evolution mensuelle - retard réel vs prédit", "echarts_timeseries_line",
     line_params(["taux_retard_reel", "taux_retard_pred"]), 12),
    ("Taux de retard prédit par compagnie", "echarts_timeseries_bar",
     bar_params("carrier_code", ["taux_retard_pred"], row_limit=15), 6),
    ("Heure de départ prévue - taux prédit", "echarts_timeseries_bar",
     bar_params("dep_time_block", ["taux_retard_pred"], row_limit=24), 6),
    ("Effectifs réel x prédit", "echarts_timeseries_bar",
     bar_params("arr_del15", ["nb_predictions"], groupby=["prediction"],
                row_limit=10), 12),
]


def chart_yaml(chart_id: int, name: str, viz: str, params: dict) -> dict:
    params = dict(params)
    params["slice_id"] = chart_id
    queries = [{
        "filters": [], "extras": {"having": "", "where": ""},
        "applied_time_extras": {}, "columns": [],
        "metrics": params.get("metric") and [params["metric"]] or params.get("metrics", []),
        "annotation_layers": [], "series_limit": 0,
        "group_others_when_limit_reached": False, "order_desc": True,
        "url_params": {}, "custom_params": {}, "custom_form_data": {},
    }]
    query_context = json.dumps({
        "datasource": {"id": 1, "type": "table"}, "force": False,
        "queries": queries, "form_data": params,
        "result_format": "json", "result_type": "full",
    })
    return {
        "slice_name": name, "description": None, "certified_by": None,
        "certification_details": None, "viz_type": viz, "params": params,
        "query_context": query_context, "cache_timeout": None,
        "uuid": uid("chart", str(chart_id), name), "version": "1.0.0",
        "dataset_uuid": DATASET_UUID,
    }


def safe_name(s: str) -> str:
    return "".join(c if (c.isascii() and c.isalnum()) or c in "-_" else "_"
                   for c in s).strip("_")[:80]


def dashboard_yaml(chart_meta: list[dict]) -> dict:
    """chart_meta : [{id, name, uuid, width}]"""
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"children": ["GRID_ID"], "id": "ROOT_ID", "type": "ROOT"},
        "GRID_ID": {"children": [], "id": "GRID_ID", "parents": ["ROOT_ID"], "type": "GRID"},
        "HEADER_ID": {"id": "HEADER_ID", "meta": {"text": "Prediction des retards"},
                      "type": "HEADER"},
    }
    rows, i = [], 0
    while i < len(chart_meta):
        row_charts, row_width = [], 0
        row_id = f"ROW-{uid('row', str(i))[:22]}"
        while i < len(chart_meta) and row_width + chart_meta[i]["width"] <= 12:
            c = chart_meta[i]
            node_id = f"CHART-explore-{c['id']}-1"
            row_charts.append(node_id)
            position[node_id] = {
                "children": [], "id": node_id,
                "meta": {"chartId": c["id"], "height": 50, "sliceName": c["name"],
                         "uuid": c["uuid"], "width": c["width"]},
                "parents": ["ROOT_ID", "GRID_ID", row_id], "type": "CHART",
            }
            row_width += c["width"]
            i += 1
        position[row_id] = {
            "children": row_charts, "id": row_id,
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
            "parents": ["ROOT_ID", "GRID_ID"], "type": "ROW",
        }
        rows.append(row_id)
    position["GRID_ID"]["children"] = rows   # HEADER_ID est un noeud isole, comme dans l'export batch

    ids = [c["id"] for c in chart_meta]
    chart_configuration = {
        str(c["id"]): {"id": c["id"],
                       "crossFilters": {"scope": "global",
                                        "chartsInScope": [x for x in ids if x != c["id"]]}}
        for c in chart_meta
    }
    return {
        "dashboard_title": "Prediction des retards",
        "description": "Dashboard M3 : predictions Spark MLlib (retard a l'arrivee >= 15 min) - Wissal",
        "css": "", "slug": None, "certified_by": "", "certification_details": "",
        "published": False, "uuid": DASHBOARD_UUID, "position": position,
        "metadata": {
            "chart_configuration": chart_configuration,
            "global_chart_configuration": {
                "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
                "chartsInScope": ids},
            "native_filter_configuration": [],
            "chart_customization_config": [],
            "map_label_colors": {}, "shared_label_colors": [],
            "color_scheme": "", "refresh_frequency": 0,
            "color_scheme_domain": [], "expanded_slices": {},
            "label_colors": {}, "timed_refresh_immune_slices": [],
            "cross_filters_enabled": True, "default_filters": "{}",
        },
        "theme_uuid": None, "version": "1.0.0",
    }


def metadata_yaml() -> dict:
    # manifest racine de l'export : 3 lignes seulement (comme performance_des_vols.zip)
    return {
        "version": "1.0.0", "type": "Dashboard",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def database_yaml() -> dict:
    return {
        "database_name": "FlightDelay Gold",
        "sqlalchemy_uri": "postgresql+psycopg2://flightdelay:XXXXXXXXXX@postgres:5432/flightdelay",
        "password": "XXXXXXXXXX", "cache_timeout": None, "expose_in_sqllab": True,
        "allow_run_async": False, "allow_ctas": False, "allow_cvas": False,
        "allow_dml": False, "allow_file_upload": False,
        "extra": {"allows_virtual_table_explore": True, "metadata_params": {}},
        "impersonate_user": False, "configuration_method": "dynamic_form",
        "uuid": DB_UUID, "version": "1.0.0",
    }


def main() -> int:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    export_dir = ROOT / ".tmp_dashboard_export" / f"dashboard_export_{stamp}"
    if export_dir.parent.exists():
        shutil.rmtree(export_dir.parent)
    base = export_dir
    (base / "charts").mkdir(parents=True)
    (base / "dashboards").mkdir(parents=True)
    (base / "databases").mkdir(parents=True)
    (base / "datasets" / "FlightDelay_Gold").mkdir(parents=True)

    def dump(path: Path, data: dict) -> None:
        path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False),
                        encoding="utf-8")

    dump(base / "metadata.yaml", metadata_yaml())
    dump(base / "databases" / "FlightDelay_Gold.yaml", database_yaml())
    dump(base / "datasets" / "FlightDelay_Gold" / "gold_predictions_1.yaml", dataset_yaml())

    chart_meta = []
    for i, (name, viz, params, width) in enumerate(CHARTS, start=1):
        chart_uuid = uid("chart", str(i), name)
        dump(base / "charts" / f"{safe_name(name)}_{i}.yaml",
             chart_yaml(i, name, viz, params))
        chart_meta.append({"id": i, "name": name, "uuid": chart_uuid, "width": width})

    dump(base / "dashboards" / "Prediction_des_retards_1.yaml", dashboard_yaml(chart_meta))

    OUT_ZIP.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(OUT_ZIP, "w", zipfile.ZIP_DEFLATED) as z:
        for f in sorted(base.rglob("*")):
            if f.is_file():
                z.write(f, f.relative_to(base.parent))
    shutil.rmtree(base.parent)
    print(f"[OK] {OUT_ZIP} ({OUT_ZIP.stat().st_size / 1024:.0f} Ko, {len(CHARTS)} charts)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
