"""
Module de nettoyage PySpark PARTAGE (batch + streaming).

[TACHE COMMUNE M1 + M2 - PART M1] : ecrit et teste cote batch par Samia (Membre 1).
La fiche prevoit "un module PySpark unique, partage par les deux chemins" : Hajar (Membre 2)
reutilise ces fonctions dans Spark Structured Streaming, sans les reecrire.

Les fonctions ne lisent ni n'ecrivent rien : elles prennent un DataFrame et rendent un DataFrame.
Elles fonctionnent donc en batch (spark.read) comme en streaming (spark.readStream).

Enchainement :
    df = to_silver_columns(bronze_df, pseudo_key)   # renommage + types + flight_id + pseudonymisation
    df = add_validation(df)                         # regles R00, R01, R03-R15 (flight_schema.py)
    df = add_duplicate_flag(df)                     # regle R02 (batch ; le streaming utilise un watermark)
    silver_df, quarantine_df = split_silver_quarantine(df)
"""
from __future__ import annotations

from datetime import datetime

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from src.common import flight_schema as fs

DERIVED = {"flight_id", "tail_number_hash", "_silver_ts"}
TRACE_COLUMNS = {"_source", "_source_file", "_ingestion_ts"}


# ----------------------------------------------------------------------------------------
# 1. Renommage + conversion de types
# ----------------------------------------------------------------------------------------
def _clean_text(c: Column) -> Column:
    """Texte BTS -> texte sans espaces autour ; chaine vide -> NULL."""
    t = F.trim(c.cast("string"))
    return F.when(t == "", F.lit(None)).otherwise(t)


def _parse(dtype: str, raw: Column) -> Column:
    if dtype == "string":
        return raw
    if dtype == "date":
        return F.to_date(raw, "yyyy-MM-dd")
    if dtype == "double":
        return raw.cast("double")
    if dtype == "int":
        # BTS ecrit souvent "1.00" : on passe par double, et on refuse les decimales ("1.50")
        d = raw.cast("double")
        return F.when(d == F.floor(d), d.cast("int"))
    if dtype == "timestamp":
        return raw.cast("timestamp")
    raise ValueError(dtype)


def to_silver_columns(df: DataFrame, pseudo_key: str, processing_ts: datetime | None = None) -> DataFrame:
    """
    Bronze (noms BTS, texte) -> colonnes Silver typees (flight_schema.SILVER_FIELDS).
    Ajoute aussi :
      _cast_errors : colonnes dont la valeur n'a pas pu etre convertie (regle R00)
      _raw         : valeurs BTS d'origine (struct), conservees pour la quarantaine
      _year/_month : partition Bronze, si presente
    """
    if not pseudo_key:
        raise ValueError("PSEUDO_KEY vide : definir la cle de pseudonymisation dans le .env")

    selected, cast_errors = [], []
    for f in fs.SILVER_FIELDS:
        if f.name in DERIVED:
            continue
        if f.source not in df.columns:
            # ex. en streaming, _source_file peut ne pas exister
            selected.append(F.lit(None).cast(f.dtype).alias(f.name))
            continue
        if f.name in TRACE_COLUMNS:
            selected.append(F.col(f.source).cast(f.dtype).alias(f.name))
            continue
        raw = _clean_text(F.col(f.source))
        parsed = _parse(f.dtype, raw)
        selected.append(parsed.alias(f.name))
        cast_errors.append(F.when(raw.isNotNull() & parsed.isNull(), F.lit(f.name)))

    # pseudonymisation de l'immatriculation (fiche, section 5) : la valeur en clair n'est pas gardee en Silver
    tail = _clean_text(F.col("Tail_Number")) if "Tail_Number" in df.columns else F.lit(None).cast("string")
    selected.append(
        F.when(tail.isNotNull(), F.sha2(F.concat_ws("|", F.lit(pseudo_key), F.upper(tail)), 256))
        .alias("tail_number_hash")
    )

    sources = [f.source for f in fs.SILVER_FIELDS if f.source and f.source in df.columns
               and f.name not in TRACE_COLUMNS]
    selected.append(F.struct(*[F.col(s).cast("string").alias(s) for s in sources]).alias("_raw"))
    selected.append(F.filter(F.array(*cast_errors), lambda x: x.isNotNull()).alias("_cast_errors"))
    for part in ("_year", "_month"):
        if part in df.columns:
            selected.append(F.col(part))

    out = df.select(*selected)
    ts = F.lit(processing_ts).cast("timestamp") if processing_ts else F.current_timestamp()
    components_ok = F.lit(True)
    for c in fs.FLIGHT_ID_COMPONENTS:
        components_ok = components_ok & F.col(c).isNotNull()
    return (
        out.withColumn("flight_id", F.when(components_ok, fs.flight_id_col()))
        .withColumn("_silver_ts", ts)
    )


# ----------------------------------------------------------------------------------------
# 2. Regles de validation (definies dans flight_schema.VALIDATION_RULES)
# ----------------------------------------------------------------------------------------
def _cols(rule: dict) -> list[str]:
    return rule.get("columns") or [rule["column"]]


def _violations(rule: dict) -> list[Column]:
    """Une colonne 'raison' par colonne testee : 'Rxx:colonne' si la regle est violee, sinon NULL."""
    kind, rid = rule["rule"], rule["id"]

    def reason(cond: Column, col_name: str) -> Column:
        return F.when(cond, F.lit(f"{rid}:{col_name}"))

    if kind == "castable":
        return [F.when(F.size("_cast_errors") > 0, F.concat(F.lit(f"{rid}:"), F.array_join("_cast_errors", ",")))]
    if kind == "unique":
        return []  # traite par add_duplicate_flag
    if kind == "not_null":
        return [reason(F.col(c).isNull(), c) for c in _cols(rule)]
    if kind == "between":
        out = []
        for c in _cols(rule):
            dtype = fs.FIELDS_BY_NAME[c].dtype
            lo, hi = F.lit(rule["min"]).cast(dtype), F.lit(rule["max"]).cast(dtype)
            out.append(reason(F.col(c).isNotNull() & ~F.col(c).between(lo, hi), c))
        return out
    if kind == "regex":
        return [reason(F.col(c).isNotNull() & ~F.col(c).rlike(rule["pattern"]), c) for c in _cols(rule)]
    if kind == "in_set":
        return [reason(F.col(c).isNotNull() & ~F.col(c).isin(rule["values"]), c) for c in _cols(rule)]
    if kind == "not_both":
        a, b = _cols(rule)
        return [reason((F.col(a) == 1) & (F.col(b) == 1), f"{a}+{b}")]
    if kind == "consistent_date":
        d = F.col("flight_date")
        bad = d.isNotNull() & (
            (F.col("year") != F.year(d)) | (F.col("month") != F.month(d)) | (F.col("day_of_month") != F.dayofmonth(d))
        )
        return [reason(bad, "flight_date")]
    if kind == "arr_delay_explained":
        bad = F.col("arr_delay_min").isNull() & (F.col("cancelled") == 0) & (F.col("diverted") == 0)
        return [reason(bad, "arr_delay_min")]
    if kind == "target_consistent":
        expected = (F.col("arr_delay_min") >= 15).cast("int")
        bad = F.col("arr_delay_min").isNotNull() & (F.col("arr_del15").isNull() | (F.col("arr_del15") != expected))
        return [reason(bad, "arr_del15")]
    raise ValueError(f"Regle inconnue : {kind}")


def add_validation(df: DataFrame) -> DataFrame:
    """Ajoute _reject_reasons (-> quarantaine) et _warn_reasons (-> rapport qualite)."""
    rejects, warns = [], []
    for rule in fs.VALIDATION_RULES:
        (rejects if rule["severity"] == "reject" else warns).extend(_violations(rule))
    return (
        df.withColumn("_reject_reasons", F.filter(F.array(*rejects), lambda x: x.isNotNull()))
        .withColumn("_warn_reasons", F.filter(F.array(*warns), lambda x: x.isNotNull()))
    )


def add_duplicate_flag(df: DataFrame) -> DataFrame:
    """
    Regle R02 (batch) : un seul exemplaire par flight_id. On garde la ligne la plus recemment
    ingeree ; les autres recoivent la raison 'R02:flight_id' et partent en quarantaine.
    (En streaming, Hajar utilisera dropDuplicates avec un watermark.)
    """
    w = Window.partitionBy("flight_id").orderBy(F.col("_ingestion_ts").desc_nulls_last(),
                                                F.col("_source_file").desc_nulls_last())
    rn = F.row_number().over(w)
    dup = F.col("flight_id").isNotNull() & (rn > 1)
    return df.withColumn(
        "_reject_reasons",
        F.when(dup, F.concat("_reject_reasons", F.array(F.lit("R02:flight_id")))).otherwise(F.col("_reject_reasons")),
    )


# ----------------------------------------------------------------------------------------
# 3. Separation Silver / quarantaine
# ----------------------------------------------------------------------------------------
QUARANTINE_COLUMNS = ["flight_id", "_reject_reasons", "_warn_reasons", "_raw",
                      "_source", "_source_file", "_ingestion_ts", "_silver_ts"]


def split_silver_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    ok = F.size("_reject_reasons") == 0
    silver = df.filter(ok).select(*[f.name for f in fs.SILVER_FIELDS])
    extra = [c for c in ("_year", "_month") if c in df.columns]
    quarantine = df.filter(~ok).select(*QUARANTINE_COLUMNS, *extra)
    return silver, quarantine


def reason_counts(df: DataFrame, column: str) -> DataFrame:
    """Nombre de lignes par raison (Rxx:colonne) : pour le rapport qualite."""
    return (df.select(F.explode(column).alias("reason"))
            .withColumn("rule", F.split("reason", ":").getItem(0))
            .groupBy("rule", "reason").count().orderBy("rule", "reason"))
