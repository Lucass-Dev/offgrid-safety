#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Monitoring du pipeline ».

Source : index pipeline-metrics (tâche pipeline_metrics, dernière du DAG) :
    kind=task  (1 doc / tâche / run), kind=run (1 doc / run), kind=infra (HDFS, ES), kind=index (1 / index ES)
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import create_beacon_dashboard as B  # noqa: E402
from create_quality_dashboard import last  # noqa: E402
from create_usage_dashboard import KBN, req  # noqa: E402

DV = "pipeline-metrics"
DASH_ID = "offgrid-monitoring"
STATE_COLORS = {"success": "#2ecc71", "failed": "#c0392b", "upstream_failed": "#e67e22",
                "up_for_retry": "#f1c40f", "running": "#3498db", "skipped": "#95a5a6"}


def ensure_data_view() -> None:
    body = {"data_view": {"id": DV, "title": f"{DV}*", "name": "Monitoring du pipeline",
                          "timeFieldName": "@timestamp"}}
    try:
        status, _ = req("POST", "/api/data_views/data_view", body)
        print(f"data view {DV}: HTTP {status}")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        if e.code in (400, 409) or "duplicate" in detail.lower() or "already" in detail.lower():
            print(f"data view {DV}: déjà présent")
        else:
            raise


def kpi(vid: str, title: str, field: str, label: str, query: str) -> None:
    B.upsert_vis(vid, title, "metric", [last("1", field, label)], query=query)


def main() -> None:
    B.DV = DV
    ensure_data_view()
    count, terms, metric = B.count, B.terms, B.metric

    # --- KPI (valeur du run le plus récent de la période)
    kpi("mon-kpi-duration", "Durée du dernier run (s)", "duration_s", "secondes", 'kind : "run"')
    kpi("mon-kpi-success", "Tâches réussies (%)", "success_pct", "% du dernier run", 'kind : "run"')
    kpi("mon-kpi-failed", "Tâches en échec", "tasks_failed", "dernier run", 'kind : "run"')
    kpi("mon-kpi-slowest", "Tâche la plus lente", "slowest_task", "dernier run", 'kind : "run"')
    kpi("mon-kpi-hdfs", "HDFS utilisé (Go)", "hdfs_used_gb", "x2 réplicas", 'kind : "infra" and name : "hdfs"')
    kpi("mon-kpi-datanodes", "Datanodes HDFS vivants", "hdfs_live_datanodes", "sur 2",
        'kind : "infra" and name : "hdfs"')

    # --- durée par tâche
    p = B.default_params("histogram")
    p["type"] = "horizontal_bar"
    p["categoryAxes"][0]["position"] = "left"
    p["valueAxes"][0].update({"position": "bottom", "title": {"text": "secondes (moyenne)"}})
    B.upsert_vis("mon-bar-tasks", "Durée par tâche (s)", "horizontal_bar",
                 [metric("1", "avg", "duration_s", "Durée moyenne (s)"),
                  terms("2", "task_id", 40, "segment", label="Tâche")],
                 params=p, query='kind : "task"')

    B.upsert_vis("mon-pie-stage", "Temps passé par étape", "pie",
                 [metric("1", "sum", "duration_s", "Secondes"),
                  terms("2", "stage", 10, "segment", label="Étape")],
                 query='kind : "task"')

    p2 = B.default_params("histogram")
    p2["valueAxes"][0]["title"] = {"text": "Tâches"}
    B.upsert_vis("mon-hist-states", "États des tâches par run", "histogram",
                 [count(),
                  {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
                   "params": {"field": "@timestamp", "interval": "d", "min_doc_count": 1, "extended_bounds": {}}},
                  terms("3", "state", 6, "group", label="État")],
                 params=p2, query='kind : "task"', ui_state={"vis": {"colors": STATE_COLORS}})

    B.upsert_vis("mon-line-runs", "Durée des runs (s)", "line",
                 [metric("1", "max", "duration_s", "Run complet"),
                  metric("3", "max", "stage_s_1", "Ingestion (cumul)"),
                  metric("4", "max", "stage_s_3", "Formatage (cumul)"),
                  {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
                   "params": {"field": "@timestamp", "interval": "d", "min_doc_count": 1, "extended_bounds": {}}}],
                 params=B.line_params("secondes"), query='kind : "run"')

    B.upsert_vis("mon-table-problems", "Tâches en échec / retry", "table",
                 [last("3", "state", "État"), last("4", "try_number", "Essais"),
                  last("5", "duration_s", "Durée (s)"), last("6", "run_id", "Run"),
                  terms("1", "task_id", 50, "bucket", order_by="_key", label="Tâche")],
                 query='kind : "task" and (not state : "success" or try_number > 1)')

    B.upsert_vis("mon-table-infra", "Infrastructure (dernière mesure)", "table",
                 [last("2", "state", "État"), last("3", "hdfs_live_datanodes", "Datanodes"),
                  last("4", "hdfs_missing_blocks", "Blocs manquants"),
                  last("5", "hdfs_under_replicated", "Sous-répliqués"),
                  last("6", "es_status", "Cluster ES"),
                  terms("1", "name", 10, "bucket", order_by="_key", label="Composant")],
                 query='kind : "infra"')

    B.upsert_vis("mon-table-index", "Index Elasticsearch (dernière mesure)", "table",
                 [last("2", "es_docs", "Documents"), last("3", "es_store_mb", "Taille (Mo)"),
                  last("4", "state", "État"),
                  terms("1", "index", 50, "bucket", order_by="_key", label="Index")],
                 query='kind : "index"', params={**B.default_params("table"), "perPage": 15})

    grid = [
        ("mon-kpi-duration", 0, 0, 8, 6), ("mon-kpi-success", 8, 0, 8, 6), ("mon-kpi-failed", 16, 0, 8, 6),
        ("mon-kpi-slowest", 24, 0, 8, 6), ("mon-kpi-hdfs", 32, 0, 8, 6), ("mon-kpi-datanodes", 40, 0, 8, 6),
        ("mon-bar-tasks", 0, 6, 30, 22), ("mon-pie-stage", 30, 6, 18, 11), ("mon-hist-states", 30, 17, 18, 11),
        ("mon-line-runs", 0, 28, 24, 12), ("mon-table-problems", 24, 28, 24, 12),
        ("mon-table-infra", 0, 40, 24, 10), ("mon-table-index", 24, 40, 24, 16),
    ]
    panels, refs = [], []
    for n, (vid, x, y, w, h) in enumerate(grid, start=1):
        panels.append({"version": B.VERSION, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelIndex": str(n), "embeddableConfig": {"enhancements": {}},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})

    dash = {
        "attributes": {
            "title": "Offgrid Safety — Monitoring du pipeline",
            "description": "Durée et état de chaque tâche Airflow, durée des runs, temps par étape, "
                           "santé HDFS (datanodes, blocs) et Elasticsearch (cluster, index).",
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "version": 1,
            "timeRestore": True,
            "timeFrom": "now-7d",
            "timeTo": "now+1h",
            "refreshInterval": {"pause": True, "value": 0},
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
            },
        },
        "references": refs,
    }
    status, _ = req("POST", f"/api/saved_objects/dashboard/{DASH_ID}?overwrite=true", dash)
    print(f"dashboard: HTTP {status}")
    print(f"{KBN}/app/dashboards#/view/{DASH_ID}")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"HTTP {e.code}: {e.read().decode()[:500]}") from e
