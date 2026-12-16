#!/usr/bin/env python3
"""
Crée un dashboard Kibana par API (catalogue elk/kibana/apis.json).

- Chaque API : data view api-<id>-runs + dashboard « runs » (KPI durée, timeline, volumes).
- ANFR : panels détail sur api-anfr (génération, opérateur, départements).
- IGN : réutilise / complète le dashboard usage existant (ne le recrée pas ici).

Usage :
  KIBANA_URL=http://localhost:5601 python elk/kibana/create_all_api_dashboards.py
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from pathlib import Path

KBN = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
HEADERS = {
    "kbn-xsrf": "true",
    "Content-Type": "application/json",
    "Accept": "application/json",
}
CATALOG = Path(__file__).with_name("apis.json")


def req(method: str, path: str, body: dict | None = None):
    data = None if body is None else json.dumps(body).encode()
    r = urllib.request.Request(KBN + path, data=data, method=method, headers=HEADERS)
    with urllib.request.urlopen(r, timeout=60) as resp:
        raw = resp.read().decode()
        return resp.status, json.loads(raw) if raw else {}


def ensure_data_view(vid: str, pattern: str, name: str) -> None:
    body = {
        "data_view": {
            "id": vid,
            "title": pattern,
            "name": name,
            "timeFieldName": "@timestamp",
        }
    }
    try:
        status, _ = req("POST", "/api/data_views/data_view", body)
        print(f"data view {vid}: HTTP {status}")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        if e.code in (400, 409) or "duplicate" in detail.lower() or "already" in detail.lower():
            print(f"data view {vid}: déjà présent")
        else:
            raise


def default_params(vis_type: str) -> dict:
    if vis_type == "metric":
        return {
            "addTooltip": True,
            "addLegend": False,
            "type": "metric",
            "metric": {
                "percentageMode": False,
                "useRanges": False,
                "colorSchema": "Green to Red",
                "metricColorMode": "None",
                "colorsRange": [{"from": 0, "to": 10000}],
                "labels": {"show": True},
                "invertColors": False,
                "style": {
                    "bgFill": "#000",
                    "bgColor": False,
                    "labelColor": False,
                    "subText": "",
                    "fontSize": 48,
                },
            },
        }
    if vis_type == "pie":
        return {
            "type": "pie",
            "addTooltip": True,
            "addLegend": True,
            "legendPosition": "right",
            "isDonut": True,
            "labels": {"show": True, "values": True, "last_level": True, "truncate": 100},
        }
    if vis_type == "line":
        return {
            "type": "line",
            "grid": {"categoryLines": False},
            "categoryAxes": [
                {
                    "id": "CategoryAxis-1",
                    "type": "category",
                    "position": "bottom",
                    "show": True,
                    "title": {},
                    "scale": {"type": "linear"},
                    "labels": {"show": True, "truncate": 100},
                    "style": {},
                }
            ],
            "valueAxes": [
                {
                    "id": "ValueAxis-1",
                    "name": "LeftAxis-1",
                    "type": "value",
                    "position": "left",
                    "show": True,
                    "title": {"text": "Count"},
                    "scale": {"type": "linear", "mode": "normal"},
                    "labels": {"show": True},
                    "style": {},
                }
            ],
            "seriesParams": [
                {
                    "show": True,
                    "type": "line",
                    "mode": "normal",
                    "data": {"label": "Count", "id": "1"},
                    "valueAxis": "ValueAxis-1",
                    "drawLinesBetweenPoints": True,
                    "lineWidth": 2,
                    "showCircles": True,
                }
            ],
            "addTooltip": True,
            "addLegend": True,
            "legendPosition": "right",
            "times": [],
            "addTimeMarker": False,
        }
    if vis_type == "table":
        return {
            "perPage": 10,
            "showPartialRows": False,
            "showMetricsAtAllLevels": False,
            "sort": {"columnIndex": None, "direction": None},
            "showTotal": False,
            "totalFunc": "sum",
            "percentageCol": "",
        }
    return {}


def upsert_vis(
    vid: str,
    title: str,
    vis_type: str,
    aggs: list,
    data_view_id: str,
    *,
    params: dict | None = None,
) -> None:
    vis_state = {
        "title": title,
        "type": vis_type,
        "params": params or default_params(vis_type),
        "aggs": aggs,
    }
    search_source = {
        "query": {"query": "", "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    body = {
        "attributes": {
            "title": title,
            "description": "",
            "visState": json.dumps(vis_state),
            "uiStateJSON": "{}",
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(search_source)},
        },
        "references": [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": data_view_id,
            }
        ],
    }
    status, _ = req("POST", f"/api/saved_objects/visualization/{vid}?overwrite=true", body)
    print(f"  vis {vid}: HTTP {status}")


def panel(x: int, y: int, w: int, h: int, i: str) -> dict:
    return {
        "version": "8.15.3",
        "gridData": {"x": x, "y": y, "w": w, "h": h, "i": i},
        "panelIndex": i,
        "embeddableConfig": {"enhancements": {}},
        "panelRefName": f"panel_{i}",
    }


def upsert_dashboard(
    dash_id: str,
    title: str,
    description: str,
    panels: list[dict],
    refs: list[dict],
) -> None:
    dash = {
        "attributes": {
            "title": title,
            "description": description,
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": False, "hidePanelTitles": False}
            ),
            "version": 1,
            "timeRestore": True,
            "timeTo": "now",
            "timeFrom": "now-90d",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
        },
        "references": refs,
    }
    status, _ = req(
        "POST", f"/api/saved_objects/dashboard/{dash_id}?overwrite=true", dash
    )
    print(f"  dashboard {dash_id}: HTTP {status}")
    print(f"  → {KBN}/app/dashboards#/view/{dash_id}")


def create_runs_dashboard(api: dict) -> None:
    aid = api["id"]
    title = api["title"]
    runs = api["runs_index"]
    dv = runs

    ensure_data_view(dv, f"{runs}*", f"{title} — runs")

    prefix = f"api-{aid}-runs"
    metric_runs = f"{prefix}-metric-count"
    metric_dur = f"{prefix}-metric-duration"
    metric_rows = f"{prefix}-metric-rows"
    metric_files = f"{prefix}-metric-files"
    timeline = f"{prefix}-line-timeline"
    table = f"{prefix}-table-runs"

    upsert_vis(
        metric_runs,
        f"{aid} — nombre de runs",
        "metric",
        [{"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"}],
        dv,
    )
    upsert_vis(
        metric_dur,
        f"{aid} — durée moyenne (s)",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "avg",
                "params": {"field": "duration_s"},
                "schema": "metric",
            }
        ],
        dv,
    )
    upsert_vis(
        metric_rows,
        f"{aid} — lignes / points (dernier agrégat)",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "max",
                "params": {"field": "total_rows"},
                "schema": "metric",
            }
        ],
        dv,
    )
    upsert_vis(
        metric_files,
        f"{aid} — fichiers max / run",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "max",
                "params": {"field": "n_files"},
                "schema": "metric",
            }
        ],
        dv,
    )
    upsert_vis(
        timeline,
        f"{aid} — timeline des runs",
        "line",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "date_histogram",
                "params": {
                    "field": "@timestamp",
                    "timeRange": {"from": "now-90d", "to": "now"},
                    "useNormalizedEsInterval": True,
                    "scaleMetricValues": False,
                    "interval": "auto",
                    "drop_partials": False,
                    "min_doc_count": 0,
                    "extended_bounds": {},
                },
                "schema": "segment",
            },
        ],
        dv,
    )
    upsert_vis(
        table,
        f"{aid} — historique des runs",
        "table",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "max",
                "params": {"field": "duration_s"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "max",
                "params": {"field": "total_rows"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "max",
                "params": {"field": "n_files"},
                "schema": "metric",
            },
            {
                "id": "4",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "ingest_ts",
                    "orderBy": "_key",
                    "order": "desc",
                    "size": 20,
                },
                "schema": "bucket",
            },
        ],
        dv,
    )

    # CelesTrak : KPI satellites
    sat_vis = None
    if aid == "celestrak":
        sat_vis = f"{prefix}-metric-sats"
        upsert_vis(
            sat_vis,
            "CelesTrak — satellites (max)",
            "metric",
            [
                {
                    "id": "1",
                    "enabled": True,
                    "type": "max",
                    "params": {"field": "total_satellites"},
                    "schema": "metric",
                }
            ],
            dv,
        )

    panels = [
        panel(0, 0, 12, 6, "1"),
        panel(12, 0, 12, 6, "2"),
        panel(24, 0, 12, 6, "3"),
        panel(36, 0, 12, 6, "4"),
        panel(0, 6, 48, 12, "5"),
        panel(0, 18, 48, 14, "6"),
    ]
    refs = [
        {"name": "panel_1", "type": "visualization", "id": metric_runs},
        {"name": "panel_2", "type": "visualization", "id": metric_dur},
        {"name": "panel_3", "type": "visualization", "id": metric_rows},
        {"name": "panel_4", "type": "visualization", "id": metric_files},
        {"name": "panel_5", "type": "visualization", "id": timeline},
        {"name": "panel_6", "type": "visualization", "id": table},
    ]
    if sat_vis:
        panels.insert(4, panel(0, 6, 12, 6, "7"))
        # shift timeline/table down a bit conceptually — keep simple: add 5th KPI row
        refs.append({"name": "panel_7", "type": "visualization", "id": sat_vis})

    upsert_dashboard(
        f"offgrid-api-{aid}-runs",
        f"Offgrid Safety — {title} (runs)",
        f"Datavis ingestion : manifests HDFS → {runs}. "
        + "; ".join(api.get("panels") or []),
        panels,
        refs,
    )


def create_anfr_detail_dashboard() -> None:
    dv = "api-anfr"
    ensure_data_view(dv, "api-anfr*", "ANFR — Antennes (détail)")

    ids = {
        "count": "api-anfr-metric-count",
        "height": "api-anfr-metric-height",
        "gen": "api-anfr-pie-generation",
        "op": "api-anfr-pie-operator",
        "dept": "api-anfr-table-dept",
        "status": "api-anfr-pie-status",
    }
    upsert_vis(
        ids["count"],
        "ANFR — antennes indexées",
        "metric",
        [{"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"}],
        dv,
    )
    upsert_vis(
        ids["height"],
        "ANFR — hauteur moyenne (m)",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "avg",
                "params": {"field": "antenna_height_m"},
                "schema": "metric",
            }
        ],
        dv,
    )
    upsert_vis(
        ids["gen"],
        "ANFR — génération (2G/3G/4G/5G)",
        "pie",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "generation",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                },
                "schema": "segment",
            },
        ],
        dv,
    )
    upsert_vis(
        ids["op"],
        "ANFR — opérateurs",
        "pie",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "operator",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                },
                "schema": "segment",
            },
        ],
        dv,
    )
    upsert_vis(
        ids["status"],
        "ANFR — statut",
        "pie",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "status",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                },
                "schema": "segment",
            },
        ],
        dv,
    )
    upsert_vis(
        ids["dept"],
        "ANFR — top départements",
        "table",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "avg",
                "params": {"field": "antenna_height_m"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "department",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 20,
                },
                "schema": "bucket",
            },
        ],
        dv,
    )

    panels = [
        panel(0, 0, 16, 6, "1"),
        panel(16, 0, 16, 6, "2"),
        panel(32, 0, 16, 6, "3"),
        panel(0, 6, 24, 14, "4"),
        panel(24, 6, 24, 14, "5"),
        panel(0, 20, 48, 14, "6"),
    ]
    refs = [
        {"name": "panel_1", "type": "visualization", "id": ids["count"]},
        {"name": "panel_2", "type": "visualization", "id": ids["height"]},
        {"name": "panel_3", "type": "visualization", "id": ids["status"]},
        {"name": "panel_4", "type": "visualization", "id": ids["gen"]},
        {"name": "panel_5", "type": "visualization", "id": ids["op"]},
        {"name": "panel_6", "type": "visualization", "id": ids["dept"]},
    ]
    upsert_dashboard(
        "offgrid-api-anfr-detail",
        "Offgrid Safety — ANFR antennes (détail)",
        "Détail formatted ANFR : génération, opérateurs, départements, hauteurs.",
        panels,
        refs,
    )


def _with_retry(label: str, fn, attempts: int = 5, delay_s: float = 8.0) -> None:
    import time

    last: Exception | None = None
    for i in range(1, attempts + 1):
        try:
            fn()
            return
        except Exception as e:
            last = e
            print(f"  ! {label} tentative {i}/{attempts} : {e}")
            if i < attempts:
                time.sleep(delay_s * i)
    raise RuntimeError(f"{label} échoué après {attempts} essais") from last


def main() -> None:
    catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
    apis = catalog["apis"]
    print(f"Catalogue : {len(apis)} APIs → dashboards Kibana")
    for api in apis:
        print(f"\n=== {api['id']} — {api['title']} ===")
        _with_retry(f"runs-{api['id']}", lambda a=api: create_runs_dashboard(a))

    print("\n=== ANFR détail ===")
    _with_retry("anfr-detail", create_anfr_detail_dashboard)

    print("\n=== IGN ===")
    print(
        "Le dashboard relief IGN (usage) est géré par create_usage_dashboard.py "
        "(offgrid-usage-ign-relief). Les runs IGN sont dans offgrid-api-ign-runs."
    )
    print("\nOK — ouvrir Kibana → Dashboards → Offgrid Safety — …")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"HTTP {e.code}: {e.read().decode()[:500]}") from e
