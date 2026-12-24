"""
Formatage ARCEP : inventaire des GeoPackage .7z → Delta formatted/arcep/couverture.

Les .gpkg.7z restent en raw (binaire) ; la couche formatted expose 1 ligne / fichier
(opérateur, produit, trimestre, taille) pour datavis / jointures ultérieures.
"""
from __future__ import annotations

import json
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from formatting.common import LAYER_FMT, LAYER_RAW, now_iso, resolve_raw_ts, write_delta
from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_arcep")
API = "arcep"

SCHEMA = StructType(
    [
        StructField("operator", StringType()),
        StructField("product", StringType()),
        StructField("quarter", StringType()),
        StructField("source_key", StringType()),
        StructField("hdfs_key", StringType()),
        StructField("size_bytes", LongType()),
        StructField("md5", StringType()),
        StructField("zone", StringType()),
        StructField("projection", StringType()),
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

    fmt_at = now_iso()
    records = []
    for f in manifest.get("files") or []:
        records.append(
            {
                "operator": f.get("operator"),
                "product": f.get("product"),
                "quarter": f.get("quarter"),
                "source_key": f.get("source_key"),
                "hdfs_key": f.get("key"),
                "size_bytes": int(f["size"]) if f.get("size") is not None else None,
                "md5": f.get("md5"),
                "zone": manifest.get("zone"),
                "projection": manifest.get("projection"),
                "ingest_ts": ts,
                "formatted_at": fmt_at,
            }
        )
    if not records:
        raise RuntimeError(f"arcep format : aucun fichier dans {manifest_key}")

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-arcep")
    try:
        formatted = spark.createDataFrame(records, schema=SCHEMA)
        n = formatted.count()
        write_delta(formatted, dest, ts)
        log.info("arcep : %d fichiers inventoriés → %s", n, dest)
        return {
            "source": manifest_key,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
        }
    finally:
        if own_spark:
            spark.stop()
