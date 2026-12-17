#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Qualité des données ».

Source : index data-quality (1 doc / run / source / contrôle), écrit par la tâche quality_report.
Réutilise les helpers de create_beacon_dashboard.py (même mécanique saved objects).
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import create_beacon_dashboard as B  # noqa: E402
from create_usage_dashboard import KBN, req  # noqa: E402

DV = "data-quality"
DASH_ID = "offgrid-quality"
COLORS = {"ok": "#2ecc71", "warn": "#f39c12", "fail": "#c0392b"}


def ensure_data_view() -> None:
    body = {"data_view": {"id": DV, "title": f"{DV}*", "name": "Qualité des données (contrôles par run)",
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


def last(i: str, field: str, label: str) -> dict:
    """Dernière valeur (run le plus récent) d'un champ."""
    return {"id": i, "enabled": True, "type": "top_hits", "schema": "metric",
            "params": {"field": field, "aggregate": "concat", "size": 1, "sortField": "@timestamp",
                       "sortOrder": "desc", "customLabel": label}}


def main() -> None:
    B.DV = DV                      # les helpers de B référencent ce data view
    ensure_data_view()
    count, terms, metric = B.count, B.terms, B.metric

    for st in ("ok", "warn", "fail"):
        B.upsert_vis(f"quality-metric-{st}", f"Contrôles {st.upper()}", "metric", [count()],
                     query=f'status : "{st}"')

    p = B.default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Contrôles"}
    B.upsert_vis("quality-bar-source", "Contrôles par source", "histogram",
                 [count(), terms("2", "source", 20, "segment", label="Source"),
                  terms("3", "status", 3, "group", label="Statut")],
                 params=p, ui_state={"vis": {"colors": COLORS}})

    p2 = B.default_params("histogram")
    p2["valueAxes"][0]["title"] = {"text": "Contrôles"}
    B.upsert_vis("quality-hist-runs", "Évolution par run", "histogram",
                 [count(),
                  {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
                   "params": {"field": "@timestamp", "interval": "d", "min_doc_count": 1, "extended_bounds": {}}},
                  terms("3", "status", 3, "group", label="Statut")],
                 params=p2, ui_state={"vis": {"colors": COLORS}})

    B.upsert_vis("quality-table-problems", "À surveiller — contrôles warn / fail (dernier run)", "table",
                 [last("3", "status", "Statut"), last("4", "value", "Valeur"),
                  last("5", "expected", "Attendu"), last("6", "run", "Run"),
                  terms("1", "source", 20, "bucket", order_by="_key", label="Source"),
                  terms("2", "check", 50, "bucket", order_by="_key", label="Contrôle")],
                 query='status : "warn" or status : "fail"')

    B.upsert_vis("quality-table-all", "Tous les contrôles (dernière valeur)", "table",
                 [last("3", "status", "Statut"), last("4", "value", "Valeur"),
                  last("5", "expected", "Attendu"), last("6", "partition", "Partition lue"),
                  terms("1", "source", 20, "bucket", order_by="_key", label="Source"),
                  terms("2", "check", 60, "bucket", order_by="_key", label="Contrôle")],
                 params={**B.default_params("table"), "perPage": 20})

    grid = [
        ("quality-metric-ok", 0, 0, 16, 6),
        ("quality-metric-warn", 16, 0, 16, 6),
        ("quality-metric-fail", 32, 0, 16, 6),
        ("quality-bar-source", 0, 6, 28, 14),
        ("quality-hist-runs", 28, 6, 20, 14),
        ("quality-table-problems", 0, 20, 48, 12),
        ("quality-table-all", 0, 32, 48, 28),
    ]
    panels, refs = [], []
    for n, (vid, x, y, w, h) in enumerate(grid, start=1):
        panels.append({"version": B.VERSION, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelIndex": str(n), "embeddableConfig": {"enhancements": {}},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})

    dash = {
        "attributes": {
            "title": "Offgrid Safety — Qualité des données",
            "description": "Contrôles automatiques par source et par run (couches formatted et usage) : "
                           "volumes, doublons, valeurs nulles, bornes plausibles, fraîcheur, cohérence Beacon.",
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
