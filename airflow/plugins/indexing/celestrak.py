"""Indexation CelesTrak formatted → Elasticsearch api-celestrak."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import as_iso, index_formatted

API = "celestrak"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "group": {"type": "keyword"},
    "orbit": {"type": "keyword"},
    "object_name": {"type": "keyword"},
    "object_id": {"type": "keyword"},
    "norad_cat_id": {"type": "long"},
    "epoch": {"type": "keyword"},
    "mean_motion": {"type": "double"},
    "eccentricity": {"type": "double"},
    "inclination": {"type": "double"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    norad = r.get("norad_cat_id")
    group = r.get("group") or "x"
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "group": group,
        "orbit": r.get("orbit"),
        "object_name": r.get("object_name"),
        "object_id": r.get("object_id"),
        "norad_cat_id": norad,
        "epoch": r.get("epoch"),
        "mean_motion": r.get("mean_motion"),
        "eccentricity": r.get("eccentricity"),
        "inclination": r.get("inclination"),
        "indexed_at": indexed_at,
    }
    return f"{ts}:{group}:{norad}", doc


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
    max_rows: int | None = None,
) -> dict:
    return index_formatted(
        API,
        ingest_ts,
        properties=PROPS,
        build_doc=_doc,
        title="CelesTrak — satellites (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=50_000,
    )
