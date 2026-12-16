"""
Indexation usage IGN relief → Elasticsearch (sujet Step 2.4).

Lecture  : hdfs://…/datalake/usage/ign/relief (partition ingest_ts)
Écriture : index ES usage-ign-relief (docs id = ingest_ts + cell_id, overwrite)

Kibana data view : usage-ign-relief (time field @timestamp).
"""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("index_ign_relief")

LAYER_USAGE = "usage"
API = "ign"
ENTITY = "relief"
INDEX_NAME = "usage-ign-relief"
DEFAULT_ES = "http://elasticsearch:9200"


def _es_url() -> str:
    return os.getenv("ELASTICSEARCH_URL", DEFAULT_ES).rstrip("/")


def _http_json(
    method: str,
    url: str,
    body: dict | list | None = None,
    *,
    raw_body: bytes | None = None,
    content_type: str = "application/json",
) -> Any:
    data = raw_body
    if body is not None:
        data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": content_type, "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = resp.read().decode("utf-8")
            return json.loads(payload) if payload else {}
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"ES {method} {url} → HTTP {e.code}: {detail[:800]}") from e


def ensure_index_template(es: str) -> None:
    """Mapping usage : geo_point + KPI numériques (pas de .keyword sur longs textes)."""
    template = {
        "index_patterns": [f"{INDEX_NAME}*"],
        "priority": 300,
        "template": {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "cell_id": {"type": "keyword"},
                    "ingest_ts": {"type": "keyword"},
                    "terrain_class": {"type": "keyword"},
                    "lat": {"type": "double"},
                    "lon": {"type": "double"},
                    "location": {"type": "geo_point"},
                    "center_z": {"type": "double"},
                    "n_points": {"type": "integer"},
                    "n_valid": {"type": "integer"},
                    "n_nodata": {"type": "integer"},
                    "fill_ratio": {"type": "double"},
                    "z_min": {"type": "double"},
                    "z_max": {"type": "double"},
                    "z_mean": {"type": "double"},
                    "z_range": {"type": "double"},
                    "combined_at": {"type": "date"},
                    "indexed_at": {"type": "date"},
                }
            },
        },
    }
    _http_json("PUT", f"{es}/_index_template/{INDEX_NAME}", template)
    log.info("template ES %s OK", INDEX_NAME)


def ensure_kibana_data_view(kibana_url: str) -> None:
    """Crée le data view Kibana s'il n'existe pas (best-effort)."""
    body = {
        "data_view": {
            "id": INDEX_NAME,
            "title": INDEX_NAME,
            "name": "IGN relief (usage)",
            "timeFieldName": "@timestamp",
        }
    }
    req = urllib.request.Request(
        f"{kibana_url.rstrip('/')}/api/data_views/data_view",
        data=json.dumps(body).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "kbn-xsrf": "true",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            log.info("data view Kibana créé (%s)", resp.status)
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        # 409 = déjà existant
        if e.code in (409, 400) and ("already" in detail.lower() or "duplicate" in detail.lower()):
            log.info("data view Kibana déjà présent")
            return
        log.warning("data view Kibana non créé (HTTP %s): %s", e.code, detail[:300])
    except Exception as e:
        log.warning("data view Kibana non créé: %s", e)


def _row_to_doc(row: dict, indexed_at: str) -> dict:
    lat, lon = row.get("lat"), row.get("lon")
    combined = row.get("combined_at") or indexed_at
    doc = {
        "@timestamp": combined,
        "cell_id": row.get("cell_id"),
        "ingest_ts": row.get("ingest_ts"),
        "terrain_class": row.get("terrain_class"),
        "lat": lat,
        "lon": lon,
        "center_z": row.get("center_z"),
        "n_points": row.get("n_points"),
        "n_valid": row.get("n_valid"),
        "n_nodata": row.get("n_nodata"),
        "fill_ratio": row.get("fill_ratio"),
        "z_min": row.get("z_min"),
        "z_max": row.get("z_max"),
        "z_mean": row.get("z_mean"),
        "z_range": row.get("z_range"),
        "combined_at": combined,
        "indexed_at": indexed_at,
    }
    if lat is not None and lon is not None:
        doc["location"] = {"lat": float(lat), "lon": float(lon)}
    return doc


def bulk_index(es: str, docs: list[tuple[str, dict]], chunk: int = 500) -> int:
    """NDJSON bulk index ; retourne le nombre de docs envoyés."""
    if not docs:
        return 0
    sent = 0
    for i in range(0, len(docs), chunk):
        batch = docs[i : i + chunk]
        lines: list[str] = []
        for doc_id, body in batch:
            lines.append(
                json.dumps({"index": {"_index": INDEX_NAME, "_id": doc_id}})
            )
            lines.append(json.dumps(body, default=str))
        raw = ("\n".join(lines) + "\n").encode("utf-8")
        result = _http_json(
            "POST",
            f"{es}/_bulk",
            raw_body=raw,
            content_type="application/x-ndjson",
        )
        if result.get("errors"):
            # Premier item en erreur pour diagnostic
            for item in result.get("items", []):
                err = item.get("index", {}).get("error")
                if err:
                    raise RuntimeError(f"bulk ES error: {err}")
        sent += len(batch)
    return sent


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    es = _es_url()
    kibana = os.getenv("KIBANA_URL", "http://kibana:5601")
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    src = f"{root}/{LAYER_USAGE}/{API}/{ENTITY}"

    ensure_index_template(es)

    own_spark = spark is None
    spark = spark or build_spark(app_name="index-ign-relief")
    try:
        log.info("lecture Delta %s (ingest_ts=%s)", src, ingest_ts)
        usage = (
            spark.read.format("delta")
            .load(src)
            .where(F.col("ingest_ts") == ingest_ts)
        )
        if usage.limit(1).count() == 0:
            raise RuntimeError(
                f"index IGN relief : aucune ligne usage pour ingest_ts={ingest_ts}"
            )

        rows = [r.asDict(recursive=True) for r in usage.collect()]
        indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        docs = [
            (
                f"{ingest_ts}:{row['cell_id']}",
                _row_to_doc(row, indexed_at),
            )
            for row in rows
            if row.get("cell_id")
        ]
        n = bulk_index(es, docs)
        log.info("%d docs indexés → %s/%s", n, es, INDEX_NAME)

        # Refresh pour Discover immédiat
        _http_json("POST", f"{es}/{INDEX_NAME}/_refresh")
        ensure_kibana_data_view(kibana)

        return {
            "source": src,
            "index": INDEX_NAME,
            "ingest_ts": ingest_ts,
            "docs_indexed": n,
            "elasticsearch": es,
        }
    finally:
        if own_spark:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Index usage/ign/relief → Elasticsearch")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261210T150000Z)")
    a = ap.parse_args()
    summary = run(ingest_ts=a.ingest_ts)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
