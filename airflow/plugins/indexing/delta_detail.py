"""
Helper : lit une partition Delta formatted/<api>/<entité> → bulk Elasticsearch api-<api>.

Gère le cas où le format a écrit une autre partition que le pipeline_ts
(données de référence réutilisées).
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any, Callable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("index_delta_detail")

LAYER_FMT = "formatted"
DocBuilder = Callable[[dict, str, str], tuple[str, dict]]


def resolve_partition_ts(df, preferred_ts: str) -> str:
    if df.where(F.col("ingest_ts") == preferred_ts).limit(1).count() > 0:
        return preferred_ts
    rows = (
        df.select("ingest_ts")
        .distinct()
        .orderBy(F.col("ingest_ts").desc())
        .limit(1)
        .collect()
    )
    if not rows:
        raise RuntimeError("aucune partition ingest_ts dans la table Delta")
    chosen = rows[0]["ingest_ts"]
    log.warning("partition %s absente → indexation de %s", preferred_ts, chosen)
    return chosen


def ensure_template(es: str, index: str, properties: dict) -> None:
    template = {
        "index_patterns": [f"{index}*"],
        "priority": 300,
        "template": {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"properties": properties},
        },
    }
    http_json("PUT", f"{es}/_index_template/{index}", template)


def index_formatted(
    api: str,
    ingest_ts: str,
    *,
    properties: dict,
    build_doc: DocBuilder,
    title: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
    max_rows: int | None = None,
    default_max_rows: int = 50_000,
    env_max_key: str | None = None,
) -> dict:
    es = es_url()
    index = f"api-{api}"
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    src = f"{root}/{LAYER_FMT}/{table(api)}"

    limit = max_rows
    if limit is None:
        key = env_max_key or f"{api.upper()}_INDEX_MAX_ROWS"
        limit = int(os.getenv(key, str(default_max_rows)))

    ensure_template(es, index, properties)

    own_spark = spark is None
    spark = spark or build_spark(app_name=f"index-{api}")
    try:
        log.info("lecture Delta %s (préféré ingest_ts=%s)", src, ingest_ts)
        base = spark.read.format("delta").load(src)
        ts = resolve_partition_ts(base, ingest_ts)
        df = base.where(F.col("ingest_ts") == ts)
        if df.limit(1).count() == 0:
            raise RuntimeError(f"index {api} : aucune ligne formatted pour {ts}")

        total = df.count()
        sample = df if limit <= 0 or total <= limit else df.limit(limit)
        indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

        docs: list[tuple[str, dict]] = []
        for row in sample.toLocalIterator():
            r = row.asDict(recursive=True)
            docs.append(build_doc(r, ts, indexed_at))

        n = bulk_index(es, index, docs)
        http_json("POST", f"{es}/{index}/_refresh")
        ensure_data_view(
            title=title,
            index_pattern=f"{index}*",
            data_view_id=index,
            name=title,
        )
        return {
            "source": src,
            "index": index,
            "ingest_ts": ts,
            "rows_formatted": total,
            "docs_indexed": n,
            "capped": total > n,
        }
    finally:
        if own_spark:
            try:
                spark.stop()
            except Exception as exc:
                log.warning("spark.stop() ignoré : %s", exc)


def as_iso(value: Any, fallback: str) -> str:
    if value is None:
        return fallback
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def arr_mean(values: list | None) -> float | None:
    if not values:
        return None
    nums = [float(v) for v in values if v is not None]
    if not nums:
        return None
    return sum(nums) / len(nums)
