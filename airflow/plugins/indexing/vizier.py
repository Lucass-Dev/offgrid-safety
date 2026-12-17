"""Indexation VizieR formatted → Elasticsearch api-vizier."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import as_iso, index_formatted

API = "vizier"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "hip": {"type": "long"},
    "ra_deg": {"type": "double"},
    "dec_deg": {"type": "double"},
    "vmag": {"type": "double"},
    "pm_ra": {"type": "double"},
    "pm_de": {"type": "double"},
    "parallax_mas": {"type": "double"},
    "b_v": {"type": "double"},
    "sp_type": {"type": "keyword"},
    "nav_name": {"type": "keyword"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    hip = r.get("hip")
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "hip": hip,
        "ra_deg": r.get("ra_deg"),
        "dec_deg": r.get("dec_deg"),
        "vmag": r.get("vmag"),
        "pm_ra": r.get("pm_ra"),
        "pm_de": r.get("pm_de"),
        "parallax_mas": r.get("parallax_mas"),
        "b_v": r.get("b_v"),
        "sp_type": r.get("sp_type"),
        "nav_name": r.get("nav_name"),
        "indexed_at": indexed_at,
    }
    return f"{ts}:{hip}", doc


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
        title="VizieR — étoiles (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=50_000,
    )
