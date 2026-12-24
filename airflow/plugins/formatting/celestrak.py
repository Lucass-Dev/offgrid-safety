"""
Formatage CelesTrak : OMM JSON → Delta formatted/celestrak/orbites.

1 ligne / satellite (union des 4 groupes).
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from formatting.common import LAYER_FMT, LAYER_RAW, now_iso, resolve_raw_ts, write_delta
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_celestrak")
API = "celestrak"

GROUPS = {
    "globalstar": "LEO",
    "iridium-NEXT": "LEO",
    "inmarsat": "GEO",
    "alphasat": "GEO",
}


def _read_group(spark: SparkSession, src: str, group: str, orbit: str, ingest_ts: str) -> DataFrame:
    path = f"{src}/{group}.json"
    df = spark.read.option("multiline", "true").json(path)
    return df.select(
        F.lit(group).alias("group"),
        F.lit(orbit).alias("orbit"),
        F.col("OBJECT_NAME").cast("string").alias("object_name"),
        F.col("OBJECT_ID").cast("string").alias("object_id"),
        F.col("NORAD_CAT_ID").cast("long").alias("norad_cat_id"),
        F.col("EPOCH").cast("string").alias("epoch"),
        F.col("MEAN_MOTION").cast("double").alias("mean_motion"),
        F.col("ECCENTRICITY").cast("double").alias("eccentricity"),
        F.col("INCLINATION").cast("double").alias("inclination"),
        F.col("RA_OF_ASC_NODE").cast("double").alias("ra_of_asc_node"),
        F.col("ARG_OF_PERICENTER").cast("double").alias("arg_of_pericenter"),
        F.col("MEAN_ANOMALY").cast("double").alias("mean_anomaly"),
        F.col("BSTAR").cast("double").alias("bstar"),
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

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-celestrak")
    try:
        frames = []
        for group, orbit in GROUPS.items():
            log.info("lecture %s/%s.json", src, group)
            frames.append(_read_group(spark, src, group, orbit, ts))
        formatted = frames[0]
        for other in frames[1:]:
            formatted = formatted.unionByName(other, allowMissingColumns=True)
        formatted = formatted.where(F.col("norad_cat_id").isNotNull())
        n = formatted.count()
        if n == 0:
            raise RuntimeError("celestrak format : 0 satellite")
        write_delta(formatted, dest, ts)
        log.info("celestrak : %d satellites → %s", n, dest)
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
        }
    finally:
        if own_spark:
            spark.stop()
