"""Indexation Vigilance formatted → Elasticsearch api-vigilance."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import as_iso, index_formatted

API = "vigilance"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "product_datetime": {"type": "keyword"},
    "echeance": {"type": "keyword"},
    "domain_id": {"type": "keyword"},
    "max_color_id": {"type": "integer"},
    "color": {"type": "keyword"},
    "global_max_color_id": {"type": "integer"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    echeance = r.get("echeance") or "x"
    domain = r.get("domain_id") or "x"
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "product_datetime": r.get("product_datetime"),
        "echeance": echeance,
        "domain_id": domain,
        "max_color_id": r.get("max_color_id"),
        "color": r.get("color"),
        "global_max_color_id": r.get("global_max_color_id"),
        "indexed_at": indexed_at,
    }
    return f"{ts}:{echeance}:{domain}", doc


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
        title="Vigilance — départements (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=50_000,
    )
