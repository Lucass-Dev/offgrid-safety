"""
Indexe les _manifest.json de chaque API (HDFS raw/<api>/<entité>/<ingest_ts>/)
vers Elasticsearch : api-<api>-runs

Permet un dashboard Kibana par API dès l'ingestion (KPI run, durée, volumes).
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from hdfs import InsecureClient

from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json
from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client
from ingestion.lake_paths import table

log = logging.getLogger("index_manifests")

# Aligné sur elk/kibana/apis.json
APIS = [
    "anfr",
    "ign",
    "openmeteo",
    "vigilance",
    "arcep",
    "celestrak",
    "vizier",
    "jpl",
]


def _flatten_manifest(api: str, ingest_ts: str, manifest: dict, indexed_at: str) -> dict:
    """Aplatit un manifeste pour ES (champs filtrables)."""
    quality = manifest.get("quality") or {}
    completed = manifest.get("completed_at") or indexed_at
    doc: dict[str, Any] = {
        "@timestamp": completed,
        "api": api,
        "ingest_ts": ingest_ts,
        "source": manifest.get("source"),
        "run_date": manifest.get("run_date"),
        "pipeline_ts": manifest.get("pipeline_ts") or ingest_ts,
        "duration_s": manifest.get("duration_s"),
        "completed_at": completed,
        "indexed_at": indexed_at,
        "attribution": manifest.get("attribution"),
        "manifest": json.dumps(manifest, default=str)[:8000],
    }
    # Métriques courantes selon les APIs
    if isinstance(quality, dict):
        if "total_rows" in quality:
            doc["total_rows"] = quality["total_rows"]
        if "points" in quality:
            doc["n_points"] = quality["points"]
        if "no_data" in quality:
            doc["n_nodata"] = quality["no_data"]
        # celestrak: quality = {group: {satellites: N, ...}}
        if all(isinstance(v, dict) for v in quality.values()) and quality:
            sats = []
            for g, q in quality.items():
                if isinstance(q, dict) and "satellites" in q:
                    sats.append(q["satellites"])
                    doc[f"satellites_{g}"] = q["satellites"]
            if sats:
                doc["total_satellites"] = sum(sats)
    files = manifest.get("files")
    if isinstance(files, list):
        doc["n_files"] = len(files)
    elif isinstance(files, dict):
        doc["n_files"] = len(files)
    return doc


def ensure_runs_template(es: str, api: str) -> None:
    index = f"api-{api}-runs"
    template = {
        "index_patterns": [f"{index}*"],
        "priority": 250,
        "template": {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "api": {"type": "keyword"},
                    "ingest_ts": {"type": "keyword"},
                    "source": {"type": "keyword"},
                    "run_date": {"type": "keyword"},
                    "pipeline_ts": {"type": "keyword"},
                    "duration_s": {"type": "double"},
                    "total_rows": {"type": "long"},
                    "total_satellites": {"type": "long"},
                    "n_files": {"type": "integer"},
                    "n_points": {"type": "long"},
                    "n_nodata": {"type": "long"},
                    "completed_at": {"type": "date"},
                    "indexed_at": {"type": "date"},
                    "manifest": {"type": "text"},
                }
            },
        },
    }
    http_json("PUT", f"{es}/_index_template/{index}", template)


def run(
    ingest_ts: str,
    *,
    apis: list[str] | None = None,
    client: InsecureClient | None = None,
    hdfs_base: str | None = None,
) -> dict:
    import os

    es = es_url()
    base = (hdfs_base or os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE)).rstrip("/")
    client = client or hdfs_client()
    targets = apis or APIS
    indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    summary: dict[str, Any] = {"ingest_ts": ingest_ts, "by_api": {}}

    for api in targets:
        ensure_runs_template(es, api)
        index = f"api-{api}-runs"
        key = f"{base}/raw/{table(api)}/{ingest_ts}/_manifest.json"
        try:
            with client.read(key) as reader:
                raw = reader.read()
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8")
            manifest = json.loads(raw)
        except Exception as exc:
            log.warning("manifest introuvable %s : %s", key, exc)
            summary["by_api"][api] = {"status": "missing", "path": key}
            continue

        doc = _flatten_manifest(api, ingest_ts, manifest, indexed_at)
        n = bulk_index(es, index, [(f"{ingest_ts}", doc)])
        http_json("POST", f"{es}/{index}/_refresh")
        ensure_data_view(
            title=f"{api} — runs",
            index_pattern=f"{index}*",
            data_view_id=index,
            name=f"API {api} (runs)",
        )
        summary["by_api"][api] = {"status": "ok", "docs": n, "index": index}
        log.info("%s → %s (%d doc)", api, index, n)

    return summary
