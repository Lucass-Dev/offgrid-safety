"""
Indexation ANFR formatted → Elasticsearch (datavis par API).

Lecture  : hdfs://…/datalake/formatted/anfr/antennes (partition ingest_ts)
Écriture : index ES api-anfr (id = ingest_ts:support_id:generation)

Pour limiter la charge : ANFR_INDEX_MAX_ROWS (défaut 50000).
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from indexing.delta_detail import resolve_partition_ts
from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("index_anfr")

LAYER_FMT = "formatted"
API = "anfr"
INDEX_NAME = "api-anfr"
DEFAULT_MAX_ROWS = 50_000


def ensure_index_template(es: str) -> None:
    template = {
        "index_patterns": [f"{INDEX_NAME}*"],
        "priority": 300,
        "template": {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "ingest_ts": {"type": "keyword"},
                    "operator": {"type": "keyword"},
                    "generation": {"type": "keyword"},
                    "status": {"type": "keyword"},
                    "department": {"type": "keyword"},
                    "insee_code": {"type": "keyword"},
                    "support_id": {"type": "long"},
                    "antenna_height_m": {"type": "double"},
                    "lat": {"type": "double"},
                    "lon": {"type": "double"},
                    "location": {"type": "geo_point"},
                    "indexed_at": {"type": "date"},
                }
            },
        },
    }
    http_json("PUT", f"{es}/_index_template/{INDEX_NAME}", template)


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
    max_rows: int | None = None,
) -> dict:
    es = es_url()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    src = f"{root}/{LAYER_FMT}/{table(API)}"
    limit = max_rows
    if limit is None:
        limit = int(os.getenv("ANFR_INDEX_MAX_ROWS", str(DEFAULT_MAX_ROWS)))

    ensure_index_template(es)

    own_spark = spark is None
    spark = spark or build_spark(app_name="index-anfr")
    try:
        base = spark.read.format("delta").load(src)
        ingest_ts = resolve_partition_ts(base, ingest_ts)     # ANFR en panne : dernier relevé complet
        log.info("lecture Delta %s (ingest_ts=%s, max_rows=%s)", src, ingest_ts, limit)
        df = base.where(F.col("ingest_ts") == ingest_ts)
        if df.limit(1).count() == 0:
            raise RuntimeError(f"index ANFR : aucune ligne formatted pour {ingest_ts}")

        total = df.count()
        sample = df if limit <= 0 or total <= limit else df.limit(limit)
        indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

        docs: list[tuple[str, dict]] = []
        for row in sample.toLocalIterator():
            r = row.asDict(recursive=True)
            lat, lon = r.get("lat"), r.get("lon")
            sid = r.get("support_id")
            gen = r.get("generation") or "x"
            doc_id = f"{ingest_ts}:{sid}:{gen}"
            ts = r.get("formatted_at") or r.get("updated_at") or indexed_at
            if hasattr(ts, "isoformat"):
                ts = ts.isoformat()
            doc = {
                "@timestamp": ts,
                "ingest_ts": ingest_ts,
                "operator": r.get("operator"),
                "generation": gen,
                "status": r.get("status"),
                "department": r.get("department"),
                "insee_code": r.get("insee_code"),
                "support_id": sid,
                "antenna_height_m": r.get("antenna_height_m"),
                "lat": lat,
                "lon": lon,
                "indexed_at": indexed_at,
            }
            if lat is not None and lon is not None:
                doc["location"] = {"lat": float(lat), "lon": float(lon)}
            docs.append((doc_id, doc))

        n = bulk_index(es, INDEX_NAME, docs)
        http_json("POST", f"{es}/{INDEX_NAME}/_refresh")
        ensure_data_view(
            title="ANFR antennes",
            index_pattern=f"{INDEX_NAME}*",
            data_view_id=INDEX_NAME,
            name="ANFR — Antennes (détail)",
        )
        return {
            "source": src,
            "index": INDEX_NAME,
            "ingest_ts": ingest_ts,
            "rows_formatted": total,
            "docs_indexed": n,
            "capped": total > n,
        }
    finally:
        if own_spark:
            spark.stop()
