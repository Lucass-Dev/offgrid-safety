"""Indexation JPL DE421 formatted (métadonnées) → Elasticsearch api-jpl."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import as_iso, index_formatted

API = "jpl"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "filename": {"type": "keyword"},
    "bytes": {"type": "long"},
    "md5": {"type": "keyword"},
    "sha256": {"type": "keyword"},
    "segments": {"type": "integer"},
    "bodies": {"type": "integer"},
    "coverage_start": {"type": "keyword"},
    "coverage_end": {"type": "keyword"},
    "years_left": {"type": "double"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "filename": r.get("filename"),
        "bytes": r.get("bytes"),
        "md5": r.get("md5"),
        "sha256": r.get("sha256"),
        "segments": r.get("segments"),
        "bodies": r.get("bodies"),
        "coverage_start": r.get("coverage_start"),
        "coverage_end": r.get("coverage_end"),
        "years_left": r.get("years_left"),
        "indexed_at": indexed_at,
    }
    return f"{ts}:de421", doc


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
        title="JPL — DE421 (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=10,
    )
