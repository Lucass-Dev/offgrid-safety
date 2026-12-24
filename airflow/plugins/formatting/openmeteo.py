"""
Formatage Open-Meteo : raw batch_*.json.gz → Delta formatted/openmeteo/previsions.

1 ligne / cellule (réponses horaires conservées en arrays numériques).
Mode hybrid : responses = {arome, complement} — pas de best_match.
"""
from __future__ import annotations

import logging

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from formatting.common import LAYER_FMT, LAYER_RAW, now_iso, resolve_raw_ts, write_delta
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_openmeteo")
API = "openmeteo"

PRIMARY_CANDIDATES = ("arome", "best_match", "complement")


def _struct_names(dtype) -> list[str]:
    return [f.name for f in dtype.fields] if isinstance(dtype, StructType) else []


def _hourly_fields(responses_dtype: StructType, src: str) -> set[str]:
    if src not in responses_dtype.fieldNames():
        return set()
    src_type = responses_dtype[src].dataType
    if not isinstance(src_type, StructType) or "hourly" not in src_type.fieldNames():
        return set()
    return set(_struct_names(src_type["hourly"].dataType))


def _hourly_col(
    primary: str,
    field: str,
    on_primary: set[str],
    on_complement: set[str],
) -> Column:
    """Ne référence que des chemins réellement présents (sinon Spark FIELD_NOT_FOUND)."""
    has_p = field in on_primary
    has_c = field in on_complement
    if has_p and has_c and primary != "complement":
        return F.coalesce(
            F.col(f"c.responses.`{primary}`.hourly.`{field}`"),
            F.col(f"c.responses.complement.hourly.`{field}`"),
        )
    if has_p:
        return F.col(f"c.responses.`{primary}`.hourly.`{field}`")
    if has_c:
        return F.col(f"c.responses.complement.hourly.`{field}`")
    return F.lit(None)


def transform(raw: DataFrame, ingest_ts: str) -> DataFrame:
    cells = raw.select(F.explode("cells").alias("c"))
    c_type = cells.schema["c"].dataType
    if not isinstance(c_type, StructType) or "responses" not in c_type.fieldNames():
        raise RuntimeError(f"openmeteo format : cells.responses absent ({c_type})")

    responses_dtype = c_type["responses"].dataType
    if not isinstance(responses_dtype, StructType):
        raise RuntimeError("openmeteo format : responses n'est pas un struct")

    resp_names = _struct_names(responses_dtype)
    primary = next((n for n in PRIMARY_CANDIDATES if n in resp_names), None)
    if primary is None:
        raise RuntimeError(
            f"openmeteo format : aucune réponse parmi {PRIMARY_CANDIDATES} "
            f"(reçu : {resp_names})"
        )

    on_primary = _hourly_fields(responses_dtype, primary)
    on_complement = _hourly_fields(responses_dtype, "complement")
    base = F.col(f"c.responses.`{primary}`")
    log.info(
        "openmeteo transform : primary=%s responses=%s hourly_primary=%s hourly_complement=%s",
        primary,
        resp_names,
        sorted(on_primary),
        sorted(on_complement),
    )

    return cells.select(
        F.col("c.cell_id").cast("string").alias("cell_id"),
        F.col("c.lat").cast("double").alias("lat"),
        F.col("c.lon").cast("double").alias("lon"),
        base.getField("elevation").cast("double").alias("elevation"),
        base.getField("timezone").cast("string").alias("timezone"),
        _hourly_col(primary, "time", on_primary, on_complement).alias("hourly_time"),
        _hourly_col(primary, "temperature_2m", on_primary, on_complement).alias(
            "temperature_2m"
        ),
        _hourly_col(primary, "precipitation", on_primary, on_complement).alias(
            "precipitation"
        ),
        _hourly_col(
            primary, "precipitation_probability", on_primary, on_complement
        ).alias("precipitation_probability"),
        _hourly_col(primary, "wind_speed_10m", on_primary, on_complement).alias(
            "wind_speed_10m"
        ),
        _hourly_col(primary, "wind_gusts_10m", on_primary, on_complement).alias(
            "wind_gusts_10m"
        ),
        _hourly_col(primary, "cloud_cover", on_primary, on_complement).alias(
            "cloud_cover"
        ),
        _hourly_col(primary, "visibility", on_primary, on_complement).alias(
            "visibility"
        ),
        _hourly_col(primary, "weather_code", on_primary, on_complement).alias(
            "weather_code"
        ),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(now_iso()).alias("formatted_at"),
    ).where(F.col("cell_id").isNotNull())


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    ts = resolve_raw_ts(API, ingest_ts)
    src = f"{root}/{LAYER_RAW}/{table(API)}/{ts}"
    dest = f"{root}/{LAYER_FMT}/{table(API)}"
    pattern = f"{src}/batch_*.json.gz"

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-openmeteo")
    try:
        log.info("lecture %s", pattern)
        raw = spark.read.option("multiline", "true").json(pattern)
        if "cells" not in raw.columns:
            raise RuntimeError(f"openmeteo format : colonne cells absente ({raw.columns})")
        formatted = transform(raw, ts)
        n = formatted.count()
        if n == 0:
            raise RuntimeError("openmeteo format : 0 cellule")
        write_delta(formatted, dest, ts)
        log.info("openmeteo : %d cellules → %s", n, dest)
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
        }
    finally:
        if own_spark:
            try:
                spark.stop()
            except Exception as exc:
                log.warning("spark.stop() ignoré : %s", exc)
