"""Indexation ARCEP formatted (inventaire fichiers) → Elasticsearch api-arcep."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import as_iso, index_formatted

API = "arcep"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "operator": {"type": "keyword"},
    "product": {"type": "keyword"},
    "quarter": {"type": "keyword"},
    "source_key": {"type": "keyword"},
    "hdfs_key": {"type": "keyword"},
    "size_bytes": {"type": "long"},
    "md5": {"type": "keyword"},
    "zone": {"type": "keyword"},
    "projection": {"type": "keyword"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    op = r.get("operator") or "x"
    product = r.get("product") or "x"
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "operator": op,
        "product": product,
        "quarter": r.get("quarter"),
        "source_key": r.get("source_key"),
        "hdfs_key": r.get("hdfs_key"),
        "size_bytes": r.get("size_bytes"),
        "md5": r.get("md5"),
        "zone": r.get("zone"),
        "projection": r.get("projection"),
        "indexed_at": indexed_at,
    }
    return f"{ts}:{product}:{op}", doc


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
        title="ARCEP — fichiers couverture (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=10_000,
    )
