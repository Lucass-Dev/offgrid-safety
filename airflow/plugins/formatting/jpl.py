"""
Formatage JPL DE421 : métadonnées SPK (manifeste) → Delta formatted/jpl/ephemerides.

Le .bsp reste binaire en raw ; formatted = 1 ligne de catalogue (corps, couverture).
"""
from __future__ import annotations

import json
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from formatting.common import LAYER_FMT, LAYER_RAW, now_iso, resolve_raw_ts, write_delta
from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_jpl")
API = "jpl"

SCHEMA = StructType(
    [
        StructField("filename", StringType()),
        StructField("bytes", LongType()),
        StructField("md5", StringType()),
        StructField("sha256", StringType()),
        StructField("segments", IntegerType()),
        StructField("bodies", ArrayType(IntegerType())),
        StructField("coverage_start", StringType()),
        StructField("coverage_end", StringType()),
        StructField("years_left", DoubleType()),
        StructField("ingest_ts", StringType()),
        StructField("formatted_at", StringType()),
    ]
)


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    ts = resolve_raw_ts(API, ingest_ts)
    base = os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE).rstrip("/")
    manifest_key = f"{base}/{LAYER_RAW}/{table(API)}/{ts}/_manifest.json"
    dest = f"{root}/{LAYER_FMT}/{table(API)}"

    client = hdfs_client()
    with client.read(manifest_key) as reader:
        raw = reader.read()
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    manifest = json.loads(raw)
    quality = manifest.get("quality") or {}

    record = {
        "filename": "de421.bsp",
        "bytes": int(quality["bytes"])
        if quality.get("bytes") is not None
        else (int(manifest["bytes"]) if manifest.get("bytes") is not None else None),
        "md5": manifest.get("md5"),
        "sha256": manifest.get("sha256"),
        "segments": int(quality["segments"]) if quality.get("segments") is not None else None,
        "bodies": [int(b) for b in (quality.get("bodies") or [])],
        "coverage_start": quality.get("coverage_start"),
        "coverage_end": quality.get("coverage_end"),
        "years_left": float(quality["years_left"])
        if quality.get("years_left") is not None
        else None,
        "ingest_ts": ts,
        "formatted_at": now_iso(),
    }

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-jpl")
    try:
        formatted = spark.createDataFrame([record], schema=SCHEMA)
        write_delta(formatted, dest, ts)
        log.info("jpl : métadonnées DE421 → %s", dest)
        return {
            "source": manifest_key,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": 1,
        }
    finally:
        if own_spark:
            spark.stop()
