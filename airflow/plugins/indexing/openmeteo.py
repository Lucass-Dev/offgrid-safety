"""Indexation Open-Meteo formatted → Elasticsearch api-openmeteo."""
from __future__ import annotations

from pyspark.sql import SparkSession

from indexing.delta_detail import arr_mean, as_iso, index_formatted

API = "openmeteo"
PROPS = {
    "@timestamp": {"type": "date"},
    "ingest_ts": {"type": "keyword"},
    "cell_id": {"type": "keyword"},
    "lat": {"type": "double"},
    "lon": {"type": "double"},
    "location": {"type": "geo_point"},
    "elevation": {"type": "double"},
    "timezone": {"type": "keyword"},
    "temp_mean_c": {"type": "double"},
    "precip_mean_mm": {"type": "double"},
    "wind_mean_kmh": {"type": "double"},
    "cloud_mean_pct": {"type": "double"},
    "indexed_at": {"type": "date"},
}


def _doc(r: dict, ts: str, indexed_at: str) -> tuple[str, dict]:
    cell = r.get("cell_id") or "x"
    lat, lon = r.get("lat"), r.get("lon")
    doc = {
        "@timestamp": as_iso(r.get("formatted_at"), indexed_at),
        "ingest_ts": ts,
        "cell_id": cell,
        "lat": lat,
        "lon": lon,
        "elevation": r.get("elevation"),
        "timezone": r.get("timezone"),
        "temp_mean_c": arr_mean(r.get("temperature_2m")),
        "precip_mean_mm": arr_mean(r.get("precipitation")),
        "wind_mean_kmh": arr_mean(r.get("wind_speed_10m")),
        "cloud_mean_pct": arr_mean(r.get("cloud_cover")),
        "indexed_at": indexed_at,
    }
    if lat is not None and lon is not None:
        doc["location"] = {"lat": float(lat), "lon": float(lon)}
    return f"{ts}:{cell}", doc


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
        title="Open-Meteo — cellules (détail)",
        spark=spark,
        datalake_uri=datalake_uri,
        max_rows=max_rows,
        default_max_rows=20_000,
    )
