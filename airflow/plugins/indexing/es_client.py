"""Helpers HTTP Elasticsearch / Kibana (sans dépendance elasticsearch-py)."""
from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from typing import Any

log = logging.getLogger("es_client")

DEFAULT_ES = "http://elasticsearch:9200"
DEFAULT_KIBANA = "http://kibana:5601"


def es_url() -> str:
    return os.getenv("ELASTICSEARCH_URL", DEFAULT_ES).rstrip("/")


def kibana_url() -> str:
    return os.getenv("KIBANA_URL", DEFAULT_KIBANA).rstrip("/")


def http_json(
    method: str,
    url: str,
    body: dict | list | None = None,
    *,
    raw_body: bytes | None = None,
    content_type: str = "application/json",
    headers: dict | None = None,
) -> Any:
    data = raw_body
    if body is not None:
        data = json.dumps(body).encode("utf-8")
    hdrs = {"Content-Type": content_type, "Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            payload = resp.read().decode("utf-8")
            return json.loads(payload) if payload else {}
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {method} {url} → {e.code}: {detail[:800]}") from e


def bulk_index(es: str, index: str, docs: list[tuple[str, dict]], chunk: int = 500) -> int:
    if not docs:
        return 0
    sent = 0
    for i in range(0, len(docs), chunk):
        batch = docs[i : i + chunk]
        lines: list[str] = []
        for doc_id, body in batch:
            lines.append(json.dumps({"index": {"_index": index, "_id": doc_id}}))
            lines.append(json.dumps(body, default=str))
        raw = ("\n".join(lines) + "\n").encode("utf-8")
        result = http_json(
            "POST",
            f"{es}/_bulk",
            raw_body=raw,
            content_type="application/x-ndjson",
        )
        if result.get("errors"):
            for item in result.get("items", []):
                err = item.get("index", {}).get("error")
                if err:
                    raise RuntimeError(f"bulk ES error: {err}")
        sent += len(batch)
    return sent


def ensure_data_view(
    title: str,
    index_pattern: str,
    *,
    data_view_id: str | None = None,
    time_field: str = "@timestamp",
    name: str | None = None,
) -> None:
    vid = data_view_id or index_pattern.replace("*", "").rstrip("-")
    body = {
        "data_view": {
            "id": vid,
            "title": index_pattern,
            "name": name or title,
            "timeFieldName": time_field,
        }
    }
    try:
        http_json(
            "POST",
            f"{kibana_url()}/api/data_views/data_view",
            body,
            headers={"kbn-xsrf": "true"},
        )
        log.info("data view %s créé", vid)
    except RuntimeError as e:
        msg = str(e).lower()
        if "409" in msg or "already" in msg or "duplicate" in msg or "400" in msg:
            log.info("data view %s déjà présent (%s)", vid, e)
        else:
            log.warning("data view %s non créé: %s", vid, e)
