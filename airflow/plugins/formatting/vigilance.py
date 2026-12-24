"""
Formatage Vigilance Météo-France : carte.json → Delta formatted/vigilance/cartes.

1 ligne / (échéance, département|domaine).
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from formatting.common import LAYER_FMT, LAYER_RAW, now_iso, resolve_raw_ts, write_delta
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_vigilance")
API = "vigilance"


def transform(raw: DataFrame, ingest_ts: str) -> DataFrame:
    periods = raw.select(
        F.col("meta.product_datetime").cast("string").alias("product_datetime"),
        F.col("product.update_time").cast("string").alias("update_time"),
        F.col("product.global_max_color_id").cast("int").alias("global_max_color_id"),
        F.explode_outer("product.periods").alias("period"),
    )
    domains = periods.select(
        "product_datetime",
        "update_time",
        "global_max_color_id",
        F.col("period.echeance").cast("string").alias("echeance"),
        F.explode_outer("period.timelaps.domain_ids").alias("dom"),
    )
    # mapping couleur via when (évite UDF)
    color = (
        F.when(F.col("dom.max_color_id") == 1, F.lit("vert"))
        .when(F.col("dom.max_color_id") == 2, F.lit("jaune"))
        .when(F.col("dom.max_color_id") == 3, F.lit("orange"))
        .when(F.col("dom.max_color_id") == 4, F.lit("rouge"))
        .otherwise(F.lit("inconnu"))
    )
    return domains.select(
        "product_datetime",
        "update_time",
        "global_max_color_id",
        "echeance",
        F.col("dom.domain_id").cast("string").alias("domain_id"),
        F.col("dom.max_color_id").cast("int").alias("max_color_id"),
        color.alias("color"),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(now_iso()).alias("formatted_at"),
    ).where(F.col("domain_id").isNotNull())


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    ts = resolve_raw_ts(API, ingest_ts)
    src = f"{root}/{LAYER_RAW}/{table(API)}/{ts}"
    dest = f"{root}/{LAYER_FMT}/{table(API)}"
    path = f"{src}/carte.json"

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-vigilance")
    try:
        log.info("lecture %s", path)
        raw = spark.read.option("multiline", "true").json(path)
        formatted = transform(raw, ts)
        n = formatted.count()
        if n == 0:
            raise RuntimeError("vigilance format : 0 domaine après explode")
        write_delta(formatted, dest, ts)
        log.info("vigilance : %d lignes → %s", n, dest)
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
        }
    finally:
        if own_spark:
            spark.stop()
