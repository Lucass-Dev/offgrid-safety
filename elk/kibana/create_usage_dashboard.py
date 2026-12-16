#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Relief IGN (usage) »."""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

KBN = os.getenv("KIBANA_URL", "http://localhost:5601").rstrip("/")
DV = "usage-ign-relief"
HEADERS = {
    "kbn-xsrf": "true",
    "Content-Type": "application/json",
    "Accept": "application/json",
}


def req(method: str, path: str, body: dict | None = None):
    data = None if body is None else json.dumps(body).encode()
    r = urllib.request.Request(KBN + path, data=data, method=method, headers=HEADERS)
    with urllib.request.urlopen(r, timeout=60) as resp:
        raw = resp.read().decode()
        return resp.status, json.loads(raw) if raw else {}


def ensure_data_view() -> None:
    """Data view usage — nécessaire avant les panels (bootstrap Docker)."""
    body = {
        "data_view": {
            "id": DV,
            "title": f"{DV}*",
            "name": "IGN relief (usage)",
            "timeFieldName": "@timestamp",
        }
    }
    try:
        status, _ = req("POST", "/api/data_views/data_view", body)
        print(f"data view {DV}: HTTP {status}")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        if e.code in (400, 409) or "duplicate" in detail.lower() or "already" in detail.lower():
            print(f"data view {DV}: déjà présent")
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
    if vis_type == "histogram":
        return {
            "type": "histogram",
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
                    "type": "histogram",
                    "mode": "stacked",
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


def upsert_vis(vid: str, title: str, vis_type: str, aggs: list, *, params: dict | None = None):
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
                "id": DV,
            }
        ],
    }
    status, _ = req("POST", f"/api/saved_objects/visualization/{vid}?overwrite=true", body)
    print(f"vis {vid}: HTTP {status} — {title}")


def ensure_altitude_map() -> None:
    """Carte chaleur Vega : grille lon/lat colorée par z_mean moyen (reds).

    Évite MapLibre, density et bind UI (erreurs Kibana Vega).
    """
    vega = {
        "$schema": "https://vega.github.io/schema/vega/v5.json",
        "description": "Carte chaleur altitude — grille lon/lat, gradient rouge",
        "padding": 12,
        "autosize": {"type": "fit", "contains": "padding"},
        "background": "#f7f9fb",
        "signals": [
            {"name": "zoom", "value": 5.3},
            {"name": "latitude", "value": 46.5},
            {"name": "longitude", "value": 2.5},
        ],
        "projections": [
            {
                "name": "projection",
                "type": "mercator",
                "scale": {"signal": "256 * pow(2, zoom) / (2 * PI)"},
                "rotate": [{"signal": "-longitude"}, 0, 0],
                "center": [0, {"signal": "latitude"}],
                "translate": [{"signal": "width/2"}, {"signal": "height/2"}],
            }
        ],
        "data": [
            {
                "name": "world",
                "url": {"%type%": "emsfile", "name": "World Countries"},
                "format": {"type": "json", "property": "features"},
            },
            {
                "name": "raw",
                "url": {
                    "index": "usage-ign-relief",
                    "body": {
                        "size": 1000,
                        "_source": ["lat", "lon", "z_mean"],
                        "query": {
                            "bool": {
                                "filter": [
                                    {"exists": {"field": "z_mean"}},
                                    {"exists": {"field": "lat"}},
                                    {"exists": {"field": "lon"}},
                                ]
                            }
                        },
                    },
                },
                "format": {"property": "hits.hits"},
                "transform": [
                    {"type": "formula", "as": "lat", "expr": "datum._source.lat"},
                    {"type": "formula", "as": "lon", "expr": "datum._source.lon"},
                    {
                        "type": "formula",
                        "as": "z_mean",
                        "expr": "datum._source.z_mean",
                    },
                    {
                        "type": "filter",
                        "expr": "isValid(datum.lat) && isValid(datum.lon) && isValid(datum.z_mean)",
                    },
                ],
            },
            {
                "name": "grid",
                "source": "raw",
                "transform": [
                    {
                        "type": "bin",
                        "field": "lon",
                        "extent": [-5.5, 10],
                        "maxbins": 36,
                        "nice": False,
                        "as": ["lon0", "lon1"],
                    },
                    {
                        "type": "bin",
                        "field": "lat",
                        "extent": [41, 51.5],
                        "maxbins": 28,
                        "nice": False,
                        "as": ["lat0", "lat1"],
                    },
                    {
                        "type": "aggregate",
                        "groupby": ["lon0", "lon1", "lat0", "lat1"],
                        "fields": ["z_mean", "z_mean"],
                        "ops": ["mean", "count"],
                        "as": ["z_avg", "n"],
                    },
                    {
                        "type": "filter",
                        "expr": "datum.n > 0 && isValid(datum.z_avg)",
                    },
                    {"type": "formula", "as": "lon_a", "expr": "datum.lon0"},
                    {"type": "formula", "as": "lat_a", "expr": "datum.lat0"},
                    {"type": "formula", "as": "lon_b", "expr": "datum.lon1"},
                    {"type": "formula", "as": "lat_b", "expr": "datum.lat1"},
                    {
                        "type": "geopoint",
                        "projection": "projection",
                        "fields": ["lon_a", "lat_a"],
                        "as": ["x0", "y0"],
                    },
                    {
                        "type": "geopoint",
                        "projection": "projection",
                        "fields": ["lon_b", "lat_b"],
                        "as": ["x1", "y1"],
                    },
                ],
            },
        ],
        "scales": [
            {
                "name": "heat",
                "type": "linear",
                "domain": {"data": "grid", "field": "z_avg"},
                "range": {"scheme": "reds"},
                "zero": False,
                "nice": True,
            }
        ],
        "legends": [
            {
                "fill": "heat",
                "title": "Altitude moy. (m)",
                "orient": "right",
                "gradientLength": 160,
            }
        ],
        "marks": [
            {
                "type": "shape",
                "from": {"data": "world"},
                "encode": {
                    "update": {
                        "fill": {"value": "#eef2f6"},
                        "stroke": {"value": "#9aa8b5"},
                        "strokeWidth": {"value": 0.7},
                    }
                },
                "transform": [{"type": "geoshape", "projection": "projection"}],
            },
            {
                "type": "rect",
                "from": {"data": "grid"},
                "encode": {
                    "update": {
                        "x": {"signal": "min(datum.x0, datum.x1)"},
                        "x2": {"signal": "max(datum.x0, datum.x1)"},
                        "y": {"signal": "min(datum.y0, datum.y1)"},
                        "y2": {"signal": "max(datum.y0, datum.y1)"},
                        "fill": {"scale": "heat", "field": "z_avg"},
                        "fillOpacity": {"value": 0.82},
                        "stroke": {"value": "#ffffff"},
                        "strokeWidth": {"value": 0.2},
                        "tooltip": {
                            "signal": "{'z_mean_m': datum.z_avg, 'cellules': datum.n, 'lon': datum.lon0, 'lat': datum.lat0}"
                        },
                    }
                },
            },
        ],
    }
    upsert_vis(
        "offgrid-vega-geo-altitude",
        "Carte chaleur — altitude (gradient rouge)",
        "vega",
        [],
        params={"spec": json.dumps(vega)},
    )


def main() -> None:
    ensure_data_view()
    upsert_vis(
        "offgrid-metric-cells",
        "Cellules IGN (usage)",
        "metric",
        [{"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"}],
    )
    upsert_vis(
        "offgrid-metric-zrange",
        "Amplitude relief moyenne (m)",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "avg",
                "params": {"field": "z_range"},
                "schema": "metric",
            }
        ],
    )
    upsert_vis(
        "offgrid-metric-fill",
        "Couverture altimétrique moyenne",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "avg",
                "params": {"field": "fill_ratio"},
                "schema": "metric",
            }
        ],
    )
    upsert_vis(
        "offgrid-metric-zmean",
        "Altitude moyenne (m)",
        "metric",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "avg",
                "params": {"field": "z_mean"},
                "schema": "metric",
            }
        ],
    )
    upsert_vis(
        "offgrid-pie-terrain",
        "Répartition des classes de terrain",
        "pie",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "terrain_class",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 10,
                },
                "schema": "segment",
            },
        ],
    )
    upsert_vis(
        "offgrid-hist-zrange",
        "Distribution de l'amplitude de relief (z_range)",
        "histogram",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "histogram",
                "params": {"field": "z_range", "interval": 200, "extended_bounds": {}},
                "schema": "segment",
            },
        ],
    )
    upsert_vis(
        "offgrid-hist-fill",
        "Distribution du fill_ratio (qualité altimétrie)",
        "histogram",
        [
            {"id": "1", "enabled": True, "type": "count", "params": {}, "schema": "metric"},
            {
                "id": "2",
                "enabled": True,
                "type": "histogram",
                "params": {"field": "fill_ratio", "interval": 0.1, "extended_bounds": {}},
                "schema": "segment",
            },
        ],
    )
    upsert_vis(
        "offgrid-table-top-relief",
        "Top cellules — relief le plus marqué",
        "table",
        [
            {
                "id": "1",
                "enabled": True,
                "type": "max",
                "params": {"field": "z_range"},
                "schema": "metric",
            },
            {
                "id": "2",
                "enabled": True,
                "type": "avg",
                "params": {"field": "z_mean"},
                "schema": "metric",
            },
            {
                "id": "3",
                "enabled": True,
                "type": "avg",
                "params": {"field": "fill_ratio"},
                "schema": "metric",
            },
            {
                "id": "4",
                "enabled": True,
                "type": "terms",
                "params": {
                    "field": "cell_id",
                    "orderBy": "1",
                    "order": "desc",
                    "size": 15,
                },
                "schema": "bucket",
            },
        ],
    )

    vega_spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "title": "Carte des cellules — classe de terrain",
        "data": {
            "url": {
                "index": "usage-ign-relief",
                "body": {
                    "size": 1000,
                    "_source": ["lat", "lon", "terrain_class", "z_range", "cell_id"],
                },
            },
            "format": {"property": "hits.hits"},
        },
        "transform": [
            {"calculate": "datum._source.lat", "as": "lat"},
            {"calculate": "datum._source.lon", "as": "lon"},
            {"calculate": "datum._source.terrain_class", "as": "terrain_class"},
            {"calculate": "datum._source.z_range", "as": "z_range"},
        ],
        "mark": {"type": "circle", "opacity": 0.75, "stroke": "#333", "strokeWidth": 0.5},
        "encoding": {
            "x": {
                "field": "lon",
                "type": "quantitative",
                "scale": {"zero": False},
                "title": "Longitude",
            },
            "y": {
                "field": "lat",
                "type": "quantitative",
                "scale": {"zero": False},
                "title": "Latitude",
            },
            "color": {
                "field": "terrain_class",
                "type": "nominal",
                "scale": {
                    "domain": ["flat", "hilly", "mountainous", "unknown"],
                    "range": ["#2ecc71", "#f39c12", "#c0392b", "#95a5a6"],
                },
                "title": "Terrain",
            },
            "size": {
                "field": "z_range",
                "type": "quantitative",
                "title": "z_range (m)",
                "scale": {"range": [30, 400]},
            },
            "tooltip": [
                {"field": "terrain_class", "type": "nominal"},
                {"field": "z_range", "type": "quantitative"},
                {"field": "lat", "type": "quantitative"},
                {"field": "lon", "type": "quantitative"},
            ],
        },
        "height": 360,
        "width": "container",
    }
    upsert_vis(
        "offgrid-vega-map",
        "Carte lat/lon — terrain & amplitude",
        "vega",
        [],
        params={"spec": json.dumps(vega_spec)},
    )

    # Carte réelle Kibana Maps : fond EMS + points geo colorés par altitude (Reds)
    ensure_altitude_map()

    panels = [
        {"version": "8.15.3", "gridData": {"x": 0, "y": 0, "w": 12, "h": 6, "i": "1"}, "panelIndex": "1", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_1"},
        {"version": "8.15.3", "gridData": {"x": 12, "y": 0, "w": 12, "h": 6, "i": "2"}, "panelIndex": "2", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_2"},
        {"version": "8.15.3", "gridData": {"x": 24, "y": 0, "w": 12, "h": 6, "i": "3"}, "panelIndex": "3", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_3"},
        {"version": "8.15.3", "gridData": {"x": 36, "y": 0, "w": 12, "h": 6, "i": "4"}, "panelIndex": "4", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_4"},
        {"version": "8.15.3", "gridData": {"x": 0, "y": 6, "w": 24, "h": 14, "i": "5"}, "panelIndex": "5", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_5"},
        {"version": "8.15.3", "gridData": {"x": 24, "y": 6, "w": 24, "h": 14, "i": "6"}, "panelIndex": "6", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_6"},
        {
            "version": "8.15.3",
            "gridData": {"x": 0, "y": 20, "w": 48, "h": 20, "i": "10"},
            "panelIndex": "10",
            "embeddableConfig": {"enhancements": {}},
            "panelRefName": "panel_10",
        },
        {"version": "8.15.3", "gridData": {"x": 0, "y": 38, "w": 24, "h": 12, "i": "7"}, "panelIndex": "7", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_7"},
        {"version": "8.15.3", "gridData": {"x": 24, "y": 38, "w": 24, "h": 12, "i": "8"}, "panelIndex": "8", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_8"},
        {"version": "8.15.3", "gridData": {"x": 0, "y": 50, "w": 48, "h": 14, "i": "9"}, "panelIndex": "9", "embeddableConfig": {"enhancements": {}}, "panelRefName": "panel_9"},
    ]
    refs = [
        {"name": "panel_1", "type": "visualization", "id": "offgrid-metric-cells"},
        {"name": "panel_2", "type": "visualization", "id": "offgrid-metric-zrange"},
        {"name": "panel_3", "type": "visualization", "id": "offgrid-metric-fill"},
        {"name": "panel_4", "type": "visualization", "id": "offgrid-metric-zmean"},
        {"name": "panel_5", "type": "visualization", "id": "offgrid-pie-terrain"},
        {"name": "panel_6", "type": "visualization", "id": "offgrid-vega-map"},
        {"name": "panel_10", "type": "visualization", "id": "offgrid-vega-geo-altitude"},
        {"name": "panel_7", "type": "visualization", "id": "offgrid-hist-zrange"},
        {"name": "panel_8", "type": "visualization", "id": "offgrid-hist-fill"},
        {"name": "panel_9", "type": "visualization", "id": "offgrid-table-top-relief"},
    ]
    dash = {
        "attributes": {
            "title": "Offgrid Safety — Relief IGN (usage)",
            "description": "KPI relief altimétrique : classes de terrain, amplitude, couverture, carte des cellules.",
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": False, "hidePanelTitles": False}
            ),
            "version": 1,
            "timeRestore": True,
            "timeTo": "now",
            "timeFrom": "now-30d",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
        },
        "references": refs,
    }
    status, _ = req(
        "POST",
        "/api/saved_objects/dashboard/offgrid-usage-ign-relief?overwrite=true",
        dash,
    )
    print(f"dashboard: HTTP {status}")
    print(f"{KBN}/app/dashboards#/view/offgrid-usage-ign-relief")


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"HTTP {e.code}: {e.read().decode()[:500]}") from e
