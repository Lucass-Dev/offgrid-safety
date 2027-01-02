"""
Formatage Vigilance Météo-France : carte.json → deux tables Delta.

formatted/vigilance/cartes    1 ligne / (échéance, département|domaine) : couleur max de la journée
formatted/vigilance/creneaux  1 ligne / (échéance, domaine, phénomène, créneau) : couleur heure par heure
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
SLOTS = "vigilance/creneaux"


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


def transform_slots(raw: DataFrame, ingest_ts: str) -> DataFrame:
    """Chronologie : couleur de chaque phénomène par créneau horaire (bornes en UTC, fin exclue)."""
    items = (
        raw.select(F.explode("product.periods").alias("p"))
        .select("p.echeance", "p.begin_validity_time", "p.end_validity_time",
                F.explode("p.timelaps.domain_ids").alias("d"))
        .select("echeance", "begin_validity_time", "end_validity_time", F.col("d.domain_id").alias("domain_id"),
                F.explode("d.phenomenon_items").alias("ph"))
        .select("echeance", "begin_validity_time", "end_validity_time", "domain_id",
                F.col("ph.phenomenon_id").alias("phenomenon_id"),
                F.col("ph.phenomenon_max_color_id").alias("max_color"),
                F.explode_outer("ph.timelaps_items").alias("t"))
    )
    # crues (phénomène 4) : pas de créneaux dans le bulletin → la couleur vaut pour toute l'échéance
    begin = F.coalesce("t.begin_time", "begin_validity_time").cast("string")
    end = F.coalesce("t.end_time", "end_validity_time").cast("string")
    return items.select(
        F.col("echeance").cast("string").alias("echeance"),
        F.col("domain_id").cast("string").alias("domain_id"),
        F.col("phenomenon_id").cast("string").alias("phenomenon_id"),
        begin.alias("begin_time"),
        end.alias("end_time"),
        F.to_timestamp(begin).cast("long").alias("begin_epoch"),
        F.to_timestamp(end).cast("long").alias("end_epoch"),
        F.coalesce("t.color_id", "max_color").cast("int").alias("color_id"),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(now_iso()).alias("formatted_at"),
    )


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
        slots = transform_slots(raw, ts)
        n_slots = slots.count()
        if n_slots == 0:
            raise RuntimeError("vigilance format : aucun créneau horaire dans la carte")
        write_delta(slots, f"{root}/{LAYER_FMT}/{SLOTS}", ts)
        log.info("vigilance : %d créneaux → %s", n_slots, f"{root}/{LAYER_FMT}/{SLOTS}")
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
            "rows_slots": n_slots,
        }
    finally:
        if own_spark:
            spark.stop()
