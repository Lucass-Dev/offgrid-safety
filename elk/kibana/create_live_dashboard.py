#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Satellites en temps réel ».

Source : index sat-live, alimenté par Kafka (sat-producer → topic sat-positions → sat-consumer).
Rafraîchissement automatique toutes les 30 s, fenêtre glissante de 15 min.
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

DV = "sat-live"
DASH_ID = "offgrid-live"
GROUP_COLORS = {"globalstar": "#e67e22", "iridium-NEXT": "#2980b9", "inmarsat": "#8e44ad", "alphasat": "#16a085"}
# Fenêtre carte : Europe de l'Ouest + Atlantique (les GEO Inmarsat/Alphasat sont à l'équateur, hors carte)
EXTENT = {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [
    [[-25, 33], [-25, 63], [35, 63], [35, 33], [-25, 33]]]}}   # sens horaire (convention d3-geo)


def ensure_data_view() -> None:
    body = {"data_view": {"id": DV, "title": f"{DV}*", "name": "Satellites en temps réel (Kafka)",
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


def live_map() -> dict:
    fields = ["lat", "lon", "group", "name", "norad", "alt_km", "elev_france_deg", "visible_france", "@timestamp"]
    return {
        "$schema": "https://vega.github.io/schema/vega/v5.json",
        "description": "Satellites d'urgence : traces des 15 dernières minutes + position actuelle",
        "padding": 8,
        "autosize": {"type": "fit", "contains": "padding"},
        "background": "#0f1b2d",
        "projections": [{"name": "projection", "type": "mercator",
                         "fit": {"signal": "data('extent')"}, "size": {"signal": "[width, height]"}}],
        "data": [
            {"name": "extent", "values": [EXTENT]},
            {"name": "france", "values": [{"type": "Feature", "properties": {},
                                           "geometry": {"type": "Polygon", "coordinates": [p]}}
                                          for p in B.FRANCE_POLYGONS]},
            {
                "name": "trail",
                "url": {"index": DV, "%context%": True, "%timefield%": "@timestamp",
                        "body": {"size": 10000, "_source": fields,
                                 "sort": [{"@timestamp": {"order": "asc"}}]}},
                "format": {"property": "hits.hits"},
                "transform": [
                    *[{"type": "formula", "as": f.replace("@", ""), "expr": f"datum._source['{f}']"} for f in fields],
                    {"type": "filter", "expr": "datum.lon > -25 && datum.lon < 35 && datum.lat > 33 && datum.lat < 63"},
                    {"type": "geopoint", "projection": "projection", "fields": ["lon", "lat"], "as": ["x", "y"]},
                ],
            },
            {
                "name": "now",
                "source": "trail",
                "transform": [
                    {"type": "window", "groupby": ["norad"], "sort": {"field": "timestamp", "order": "descending"},
                     "ops": ["row_number"], "as": ["rank"]},
                    {"type": "filter", "expr": "datum.rank == 1"},
                ],
            },
        ],
        "scales": [{"name": "group", "type": "ordinal", "domain": list(GROUP_COLORS),
                    "range": list(GROUP_COLORS.values())}],
        "legends": [{"fill": "group", "title": "Constellation", "orient": "top-left",
                     "labelColor": "#dfe6ee", "titleColor": "#dfe6ee"}],
        "marks": [
            {"type": "shape", "from": {"data": "france"},
             "encode": {"update": {"fill": {"value": "#1f3350"}, "stroke": {"value": "#6f8aa8"},
                                   "strokeWidth": {"value": 0.8}}},
             "transform": [{"type": "geoshape", "projection": "projection"}]},
            {"type": "symbol", "from": {"data": "trail"},
             "encode": {"update": {"x": {"field": "x"}, "y": {"field": "y"}, "size": {"value": 6},
                                   "fill": {"scale": "group", "field": "group"}, "fillOpacity": {"value": 0.35}}}},
            {"type": "symbol", "from": {"data": "now"},
             "encode": {"update": {
                 "x": {"field": "x"}, "y": {"field": "y"}, "size": {"value": 70},
                 "fill": {"scale": "group", "field": "group"}, "stroke": {"value": "#ffffff"},
                 "strokeWidth": {"signal": "datum.visible_france ? 1.5 : 0.3"},
                 "tooltip": {"signal": "{'satellite': datum.name, 'NORAD': datum.norad, "
                                       "'altitude km': datum.alt_km, 'élévation vue de France °': datum.elev_france_deg, "
                                       "'joignable depuis la France': datum.visible_france, 'à': datum.timestamp}"}}}},
        ],
    }


def main() -> None:
    B.DV = DV
    ensure_data_view()
    metric, terms = B.metric, B.terms
    window_last_min = "@timestamp >= now-1m"

    B.upsert_vis("live-metric-visible", "Satellites joignables depuis la France (maintenant)", "metric",
                 [metric("1", "cardinality", "norad", "satellites au-dessus du masque")],
                 query=f"visible_france : true and {window_last_min}")
    B.upsert_vis("live-metric-tracked", "Satellites suivis", "metric",
                 [metric("1", "cardinality", "norad", "en orbite, propagés toutes les 30 s")],
                 query=window_last_min)
    B.upsert_vis("live-metric-lag", "Latence Kafka → Elasticsearch", "metric",
                 [metric("1", "avg", "lag_s", "secondes (moyenne, 1 min)")], query=window_last_min)
    B.upsert_vis("live-vega-map", "Carte temps réel — traces 15 min + position actuelle", "vega", [],
                 params={"spec": json.dumps(live_map())})
    B.upsert_vis(
        "live-line-visible", "Satellites joignables depuis la France, par constellation", "line",
        [metric("1", "cardinality", "norad", "Satellites"),
         {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
          "params": {"field": "@timestamp", "interval": "30s", "min_doc_count": 1, "extended_bounds": {}}},
         terms("3", "group", 4, "group", label="Constellation")],
        params=B.line_params("Satellites"), query="visible_france : true",
        ui_state={"vis": {"colors": GROUP_COLORS}},
    )
    B.upsert_vis(
        "live-table-visible", "Satellites joignables — dernière position", "table",
        [last("3", "elev_france_deg", "Élévation (°)"), last("4", "alt_km", "Altitude (km)"),
         last("5", "group", "Constellation"), last("6", "@timestamp", "Mesure"),
         terms("1", "name", 30, "bucket", order_by="_key", label="Satellite")],
        query=f"visible_france : true and {window_last_min}",
    )

    grid = [
        ("live-metric-visible", 0, 0, 16, 7), ("live-metric-tracked", 16, 0, 16, 7),
        ("live-metric-lag", 32, 0, 16, 7),
        ("live-vega-map", 0, 7, 30, 28), ("live-table-visible", 30, 7, 18, 28),
        ("live-line-visible", 0, 35, 48, 12),
    ]
    panels, refs = [], []
    for n, (vid, x, y, w, h) in enumerate(grid, start=1):
        panels.append({"version": B.VERSION, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelIndex": str(n), "embeddableConfig": {"enhancements": {}},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})
    dash = {
        "attributes": {
            "title": "Offgrid Safety — Satellites en temps réel",
            "description": "Flux Kafka : positions SGP4 des satellites d'urgence (Globalstar, Iridium, "
                           "Inmarsat, Alphasat) toutes les 30 s → Elasticsearch sat-live.",
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "version": 1,
            "timeRestore": True,
            "timeFrom": "now-15m",
            "timeTo": "now",
            "refreshInterval": {"pause": False, "value": 30000},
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
