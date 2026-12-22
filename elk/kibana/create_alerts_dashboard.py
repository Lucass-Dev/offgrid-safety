#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Alertes du pipeline ».

Source : index pipeline-alerts, alimenté par les callbacks Airflow (airflow/plugins/monitoring/alerts.py) :
    relance   (avertissement)  une tâche a échoué, Airflow va la relancer
    echec     (critique)       une tâche a échoué sans relance restante
    run_en_echec (critique)    le run du DAG s'est terminé en échec
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import create_beacon_dashboard as B  # noqa: E402
from create_usage_dashboard import KBN, default_params, req  # noqa: E402

DV = "pipeline-alerts"
DASH_ID = "offgrid-alerts"
SEARCH_ID = "alerts-list"

INTRO = """**Alerting Airflow** : chaque tâche du DAG `offgrid_safety_datalake` déclenche une alerte quand elle échoue.

- 🟠 **relance** : la tâche a échoué, Airflow la relance automatiquement (2 relances à 10 min) ;
- 🔴 **echec** : la tâche a échoué sans relance restante ;
- 🔴 **run_en_echec** : le run complet s'est terminé en échec.

Chaque alerte est aussi écrite dans les logs Airflow et, si `ALERT_WEBHOOK_URL` est défini dans `.env`,
envoyée sur Slack / Discord / Mattermost. Test : `python -m monitoring.alerts` dans le conteneur airflow."""


def ensure_data_view() -> None:
    body = {"data_view": {"id": DV, "title": f"{DV}*", "name": "Pipeline — alertes Airflow",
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


def saved_search() -> None:
    body = {
        "attributes": {
            "title": "Alertes — dernières alertes",
            "columns": ["severity", "type", "task_id", "message", "error_class", "error", "run_id"],
            "sort": [["@timestamp", "desc"]],
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
                "query": {"query": "", "language": "kuery"}, "filter": [],
                "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})},
        },
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DV}],
    }
    status, _ = req("POST", f"/api/saved_objects/search/{SEARCH_ID}?overwrite=true", body)
    print(f"search {SEARCH_ID}: HTTP {status}")


def metric_tile(vid: str, title: str, query: str) -> None:
    p = default_params("metric")
    p["metric"]["style"]["fontSize"] = 42
    B.upsert_vis(vid, title, "metric", [B.count()], params=p, query=query)


def main() -> None:
    B.DV = DV
    ensure_data_view()
    saved_search()
    B.upsert_vis("alerts-intro", "Alerting — comment ça marche", "markdown", [],
                 params={"fontSize": 11, "openLinksInNewTab": False, "markdown": INTRO})
    metric_tile("alerts-crit", "Alertes critiques (période)", 'severity : "critique"')
    metric_tile("alerts-warn", "Relances (période)", 'severity : "avertissement"')
    metric_tile("alerts-runs", "Runs en échec (période)", 'type : "run_en_echec"')

    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Alertes"}
    B.upsert_vis("alerts-time", "Alertes par jour", "histogram",
                 [B.count(), {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
                              "params": {"field": "@timestamp", "interval": "d", "min_doc_count": 1,
                                         "extended_bounds": {}}},
                  B.terms("3", "type", 3, "group", order_by="_key", label="Type")],
                 params=p, ui_state={"vis": {"colors": {"relance": "#f39c12", "echec": "#c0392b",
                                                        "run_en_echec": "#7b241c"}}})
    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Alertes"}
    B.upsert_vis("alerts-tasks", "Tâches qui échouent le plus", "histogram",
                 [B.count(), B.terms("2", "task_id", 15, "segment", order_by="1", label="Tâche"),
                  B.terms("3", "type", 3, "group", order_by="_key", label="Type")],
                 params=p, ui_state={"vis": {"colors": {"relance": "#f39c12", "echec": "#c0392b",
                                                        "run_en_echec": "#7b241c"}}})
    B.upsert_vis("alerts-errors", "Causes d'erreur", "table",
                 [B.count(), B.terms("2", "error_class", 10, "bucket", order_by="1", label="Exception"),
                  B.terms("3", "task_id", 10, "bucket", order_by="1", label="Tâche")],
                 params={**default_params("table"), "perPage": 10})

    grid = [
        ("alerts-intro", "visualization", 0, 0, 20, 12),
        ("alerts-crit", "visualization", 20, 0, 9, 12),
        ("alerts-warn", "visualization", 29, 0, 9, 12),
        ("alerts-runs", "visualization", 38, 0, 10, 12),
        ("alerts-time", "visualization", 0, 12, 24, 13),
        ("alerts-tasks", "visualization", 24, 12, 24, 13),
        (SEARCH_ID, "search", 0, 25, 32, 16),
        ("alerts-errors", "visualization", 32, 25, 16, 16),
    ]
    panels, refs = [], []
    for n, (oid, otype, x, y, w, h) in enumerate(grid, start=1):
        panels.append({"version": B.VERSION, "type": otype,
                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelIndex": str(n), "embeddableConfig": {"enhancements": {}},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": otype, "id": oid})
    dash = {
        "attributes": {
            "title": "Offgrid Safety — Alertes du pipeline",
            "description": "Échecs et relances des tâches Airflow (callbacks → index pipeline-alerts).",
            "hits": 0, "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "version": 1, "timeRestore": True, "timeFrom": "now-30d", "timeTo": "now+1h",
            "refreshInterval": {"pause": False, "value": 60000},
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                       "filter": []})},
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
