"""
Formatage VizieR Hipparcos : stars.json (TAP) ou stars.tsv → Delta formatted/vizier/etoiles.

1 ligne / étoile. Réponse TAP brute = {metadata, data}.
"""
from __future__ import annotations

import json
import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from ingestion.vizier_hipparcos import NAV_STARS
from formatting.common import (
    LAYER_FMT,
    LAYER_RAW,
    hdfs_key,
    now_iso,
    resolve_raw_ts,
    write_delta,
)
from ingestion.transfer_hdfs import hdfs_client
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_vizier")
API = "vizier"

NAV_HIP = {hip: v[0] for hip, v in NAV_STARS.items()}   # 33 repères (source unique : ingestion)

SCHEMA = StructType(
    [
        StructField("hip", LongType()),
        StructField("ra_deg", DoubleType()),
        StructField("dec_deg", DoubleType()),
        StructField("vmag", DoubleType()),
        StructField("pm_ra", DoubleType()),
        StructField("pm_de", DoubleType()),
        StructField("parallax_mas", DoubleType()),
        StructField("b_v", DoubleType()),
        StructField("sp_type", StringType()),
        StructField("nav_name", StringType()),
        StructField("ingest_ts", StringType()),
        StructField("formatted_at", StringType()),
    ]
)


def _f(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _hdfs_text(hdfs_path: str) -> str:
    """Lit un fichier HDFS via WebHDFS."""
    client = hdfs_client()
    with client.read(hdfs_key(hdfs_path)) as reader:
        raw = reader.read()
    return raw.decode("utf-8") if isinstance(raw, bytes) else raw


def _records_from_tap(text: str, ingest_ts: str) -> list[dict]:
    payload = json.loads(text)
    cols = [m.get("name") for m in payload.get("metadata", [])]
    rows = payload.get("data", [])
    if not cols or not rows:
        raise RuntimeError("vizier TAP : metadata/data vide")
    out = []
    ts_fmt = now_iso()
    for row in rows:
        d = {c: row[i] if i < len(row) else None for i, c in enumerate(cols)}
        try:
            hip_i = int(d["HIP"]) if d.get("HIP") is not None else None
        except (TypeError, ValueError):
            hip_i = None
        out.append(
            {
                "hip": hip_i,
                "ra_deg": _f(d.get("RAICRS")),
                "dec_deg": _f(d.get("DEICRS")),
                "vmag": _f(d.get("Vmag")),
                "pm_ra": _f(d.get("pmRA")),
                "pm_de": _f(d.get("pmDE")),
                "parallax_mas": _f(d.get("Plx")),
                "b_v": _f(d.get("B-V")),
                "sp_type": str(d["SpType"]) if d.get("SpType") is not None else None,
                "nav_name": NAV_HIP.get(hip_i) if hip_i else None,
                "ingest_ts": ingest_ts,
                "formatted_at": ts_fmt,
            }
        )
    return out


def _from_tsv_spark(spark: SparkSession, path: str, ingest_ts: str):
    df = (
        spark.read.option("comment", "#")
        .option("sep", "\t")
        .option("header", "true")
        .csv(path)
    )
    cols = set(df.columns)
    return df.select(
        F.col("HIP").cast("long").alias("hip"),
        F.col("RAICRS").cast("double").alias("ra_deg"),
        F.col("DEICRS").cast("double").alias("dec_deg"),
        F.col("Vmag").cast("double").alias("vmag"),
        F.col("pmRA").cast("double").alias("pm_ra")
        if "pmRA" in cols
        else F.lit(None).cast("double").alias("pm_ra"),
        F.col("pmDE").cast("double").alias("pm_de")
        if "pmDE" in cols
        else F.lit(None).cast("double").alias("pm_de"),
        F.col("Plx").cast("double").alias("parallax_mas")
        if "Plx" in cols
        else F.lit(None).cast("double").alias("parallax_mas"),
        F.col("`B-V`").cast("double").alias("b_v")
        if "B-V" in cols
        else F.lit(None).cast("double").alias("b_v"),
        F.col("SpType").cast("string").alias("sp_type")
        if "SpType" in cols
        else F.lit(None).cast("string").alias("sp_type"),
        F.create_map(
            *[x for hip, name in NAV_HIP.items() for x in (F.lit(hip).cast("long"), F.lit(name))]
        )[F.col("HIP").cast("long")].alias("nav_name"),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(now_iso()).alias("formatted_at"),
    ).where(F.col("hip").isNotNull())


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
    spark = spark or build_spark(app_name="format-vizier")
    try:
        json_path = f"{src}/stars.json"
        tsv_path = f"{src}/stars.tsv"
        try:
            text = _hdfs_text(json_path)
            records = _records_from_tap(text, ts)
            formatted = spark.createDataFrame(records, schema=SCHEMA)
            source_file = json_path
        except Exception as json_exc:
            log.info("stars.json indisponible (%s) → essai TSV", json_exc)
            formatted = _from_tsv_spark(spark, tsv_path, ts)
            source_file = tsv_path

        n = formatted.count()
        if n == 0:
            raise RuntimeError("vizier format : 0 étoile")
        write_delta(formatted, dest, ts)
        log.info("vizier : %d étoiles → %s", n, dest)
        return {
            "source": source_file,
            "destination": dest,
            "ingest_ts": ts,
            "rows_formatted": n,
        }
    finally:
        if own_spark:
            spark.stop()
