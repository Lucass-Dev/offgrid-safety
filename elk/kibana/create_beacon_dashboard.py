#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — Beacon (zones blanches) ».

Source : index beacon-cells (1 doc / cellule zone blanche / heure de prévision).
Même mécanique que create_usage_dashboard.py (saved objects + Vega), réutilise ses helpers.

Lecture du dashboard : le sélecteur de temps choisit les heures de PRÉVISION.
    - la carte montre le statut de chaque cellule à la PREMIÈRE heure de la période
      (défaut now-1h → now+24h : l'heure courante) ; le pire statut est dans l'infobulle
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from create_usage_dashboard import KBN, default_params, req  # noqa: E402

DV = "beacon-cells"
DASH_ID = "offgrid-beacon"
VERSION = "8.15.3"
# Contour France métropolitaine + Corse (lon, lat) — mêmes polygones que la sélection des cellules
# (ingestion/open_meteo.py FRANCE_POLYGONS) : la carte n'a besoin d'aucun service externe.
FRANCE_POLYGONS = [[[2.55,51.1],[2.9,50.7],[3.6,50.5],[4.15,50.25],[4.2,50.0],[4.45,49.97],[4.7,50.1],[4.8,50.17],[4.9,50.15],[4.85,49.8],[5.4,49.6],[5.9,49.5],[6.4,49.47],[7.0,49.15],[7.6,49.05],[8.2,48.97],[7.8,48.6],[7.6,48.1],[7.55,47.6],[7.0,47.45],[6.9,47.3],[6.45,46.95],[6.1,46.6],[6.0,46.4],[6.25,46.3],[6.8,46.45],[7.05,45.95],[6.8,45.75],[7.15,45.25],[6.65,45.05],[7.05,44.7],[6.85,44.4],[7.7,44.15],[7.5,43.78],[7.0,43.5],[6.6,43.15],[5.9,43.1],[5.0,43.35],[4.4,43.45],[3.5,43.25],[3.05,42.9],[3.15,42.45],[2.6,42.35],[1.8,42.45],[1.4,42.6],[0.7,42.85],[0.0,42.7],[-0.6,42.8],[-1.4,43.05],[-1.8,43.4],[-1.45,43.6],[-1.2,44.5],[-1.25,45.5],[-1.2,46.0],[-2.2,46.9],[-2.5,47.3],[-3.4,47.7],[-4.4,47.8],[-4.8,48.3],[-4.6,48.6],[-3.5,48.85],[-2.7,48.55],[-1.6,48.65],[-1.9,49.7],[-1.25,49.7],[-1.1,49.35],[0.2,49.45],[0.15,49.7],[1.4,50.1],[1.6,50.9],[2.55,51.1]],[[9.35,43.02],[9.55,42.6],[9.55,42.1],[9.25,41.4],[9.1,41.35],[8.75,41.6],[8.6,41.95],[8.55,42.35],[8.75,42.6],[9.0,42.75],[9.35,43.02]]]


STATUS_COLORS = {"GO": "#2ecc71", "PRUDENCE": "#f39c12", "NO_GO": "#c0392b"}


def ensure_data_view() -> None:
    body = {
        "data_view": {
            "id": DV,
            "title": f"{DV}*",
            "name": "Beacon — cellules zone blanche (heure)",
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


def upsert_vis(vid: str, title: str, vis_type: str, aggs: list, *, params: dict | None = None,
               query: str = "", ui_state: dict | None = None) -> None:
    vis_state = {"title": title, "type": vis_type, "params": params or default_params(vis_type), "aggs": aggs}
    search_source = {
        "query": {"query": query, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    body = {
        "attributes": {
            "title": title,
            "description": "",
            "visState": json.dumps(vis_state),
            "uiStateJSON": json.dumps(ui_state or {}),
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(search_source)},
        },
        "references": [
            {"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DV}
        ],
    }
    status, _ = req("POST", f"/api/saved_objects/visualization/{vid}?overwrite=true", body)
    print(f"vis {vid}: HTTP {status} — {title}")


def count(i: str = "1") -> dict:
    return {"id": i, "enabled": True, "type": "count", "params": {}, "schema": "metric"}


def metric(i: str, op: str, field: str, label: str = "") -> dict:
    p = {"field": field}
    if label:
        p["customLabel"] = label
    return {"id": i, "enabled": True, "type": op, "params": p, "schema": "metric"}


def terms(i: str, field: str, size: int, schema: str, order_by: str = "1", label: str = "") -> dict:
    p = {"field": field, "orderBy": order_by, "order": "desc", "size": size,
         "otherBucket": False, "missingBucket": False}
    if label:
        p["customLabel"] = label
    return {"id": i, "enabled": True, "type": "terms", "params": p, "schema": schema}


def hourly(i: str = "2") -> dict:
    return {
        "id": i, "enabled": True, "type": "date_histogram", "schema": "segment",
        "params": {"field": "@timestamp", "interval": "h", "min_doc_count": 1, "extended_bounds": {}},
    }


def line_params(title: str) -> dict:
    p = default_params("histogram")
    p["type"] = "line"
    p["valueAxes"][0]["title"] = {"text": title}
    for s in p["seriesParams"]:
        s["type"] = "line"
        s["mode"] = "normal"
    return p


# ------------------------------------------------------------------ carte Vega
def status_map() -> dict:
    """Pire statut de chaque cellule sur la période (agrégation ES, filtres du dashboard appliqués)."""
    return {
        "$schema": "https://vega.github.io/schema/vega/v5.json",
        "description": "Beacon — statut des cellules à la première heure de la période",
        "padding": 8,
        "autosize": {"type": "fit", "contains": "padding"},
        "background": "#f7f9fb",
        "projections": [
            {
                "name": "projection",
                "type": "mercator",
                "fit": {"signal": "data('france')"},
                "size": {"signal": "[width, height]"},
            }
        ],
        "data": [
            {
                "name": "france",
                "values": [
                    {"type": "Feature", "properties": {},
                     "geometry": {"type": "Polygon", "coordinates": [poly]}}
                    for poly in FRANCE_POLYGONS
                ],
            },
            {
                "name": "cells",
                "url": {
                    "index": DV,
                    "%context%": True,
                    "%timefield%": "@timestamp",
                    "body": {
                        "size": 0,
                        "aggs": {
                            "cells": {
                                "terms": {"field": "cell_id", "size": 5000},
                                "aggs": {
                                    "rank": {"max": {"field": "status_rank"}},
                                    "first": {"top_hits": {"size": 1, "sort": [{"@timestamp": {"order": "asc"}}],
                                                           "_source": ["status", "reasons", "@timestamp"]}},
                                    "lat": {"avg": {"field": "lat"}},
                                    "lon": {"avg": {"field": "lon"}},
                                    "leo": {"min": {"field": "sat_leo_visible"}},
                                    "gust": {"max": {"field": "gusts_kmh"}},
                                    "vig": {"max": {"field": "vigilance_level"}},
                                },
                            }
                        },
                    },
                },
                "format": {"property": "aggregations.cells.buckets"},
                "transform": [
                    {"type": "formula", "as": "lat", "expr": "datum.lat.value"},
                    {"type": "formula", "as": "lon", "expr": "datum.lon.value"},
                    {"type": "formula", "as": "rank", "expr": "datum.rank.value"},
                    {"type": "formula", "as": "worst",
                     "expr": "datum.rank >= 2 ? 'NO_GO' : (datum.rank >= 1 ? 'PRUDENCE' : 'GO')"},
                    {"type": "formula", "as": "src", "expr": "datum.first.hits.hits[0]._source"},
                    {"type": "formula", "as": "status", "expr": "datum.src.status"},
                    {"type": "formula", "as": "why", "expr": "join(datum.src.reasons || [], ', ')"},
                    {"type": "formula", "as": "hour", "expr": "datum.src['@timestamp']"},
                    {"type": "filter", "expr": "isValid(datum.lat) && isValid(datum.lon)"},
                    {"type": "geopoint", "projection": "projection", "fields": ["lon", "lat"], "as": ["x", "y"]},
                ],
            },
        ],
        "scales": [
            {
                "name": "status",
                "type": "ordinal",
                "domain": list(STATUS_COLORS),
                "range": list(STATUS_COLORS.values()),
            }
        ],
        "legends": [{"fill": "status", "title": "Statut", "orient": "top-left"}],
        "marks": [
            {
                "type": "shape",
                "from": {"data": "france"},
                "encode": {
                    "update": {
                        "fill": {"value": "#e8edf2"},
                        "stroke": {"value": "#9aa8b5"},
                        "strokeWidth": {"value": 0.7},
                    }
                },
                "transform": [{"type": "geoshape", "projection": "projection"}],
            },
            {
                "type": "symbol",
                "from": {"data": "cells"},
                "encode": {
                    "update": {
                        "x": {"field": "x"},
                        "y": {"field": "y"},
                        "size": {"value": 22},
                        "fill": {"scale": "status", "field": "status"},
                        "fillOpacity": {"value": 0.85},
                        "stroke": {"value": "#333"},
                        "strokeWidth": {"value": 0.2},
                        "tooltip": {
                            "signal": "{'cellule': datum.key, 'heure (UTC)': datum.hour, 'statut': datum.status, "
                                      "'raisons': datum.why, 'pire statut sur la période': datum.worst, "
                                      "'rafales max km/h': datum.gust.value, "
                                      "'vigilance max': datum.vig.value, "
                                      "'satellites LEO (min)': datum.leo.value}"
                        },
                    }
                },
            },
        ],
    }


def main() -> None:
    ensure_data_view()

    # --- KPI
    upsert_vis("beacon-metric-cells", "Cellules en zone blanche", "metric",
               [metric("1", "cardinality", "cell_id", "Cellules")])
    upsert_vis("beacon-metric-go", "Heures-cellules GO", "metric", [count()], query='status : "GO"')
    upsert_vis("beacon-metric-nogo", "Heures-cellules NO_GO", "metric", [count()], query='status : "NO_GO"')
    upsert_vis("beacon-metric-leo", "Satellites d'urgence visibles (moy.)", "metric",
               [metric("1", "avg", "sat_leo_visible", "Globalstar + Iridium")])

    # --- carte
    upsert_vis("beacon-vega-map", "Carte — statut des zones blanches (heure de début de la période)", "vega", [],
               params={"spec": json.dumps(status_map())})

    # --- statut heure par heure
    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Cellules"}
    upsert_vis(
        "beacon-hist-status", "Statut heure par heure", "histogram",
        [count(), hourly("2"), terms("3", "status", 3, "group")],
        params=p,
        ui_state={"vis": {"colors": STATUS_COLORS}},
    )

    # --- raisons / vigilance
    upsert_vis("beacon-pie-reasons", "Raisons de PRUDENCE / NO_GO", "pie",
               [count(), terms("2", "reasons", 10, "segment")])
    upsert_vis(
        "beacon-pie-vigilance", "Vigilance Météo-France (heures-cellules)", "pie",
        [count(), terms("2", "vigilance_color", 5, "segment")],
        ui_state={"vis": {"colors": {"vert": "#2ecc71", "jaune": "#f1c40f", "orange": "#e67e22",
                                     "rouge": "#c0392b", "inconnue": "#95a5a6"}}},
    )

    # --- satellites
    upsert_vis(
        "beacon-line-sat", "Satellites visibles par heure (moyenne par cellule)", "line",
        [metric("1", "avg", "sat_globalstar_visible", "Globalstar"),
         metric("3", "avg", "sat_iridium_visible", "Iridium"),
         metric("4", "avg", "sat_geo_visible", "Inmarsat / Alphasat (GEO)"),
         hourly("2")],
        params=line_params("Satellites"),
    )

    # --- ciel : Soleil / Lune / repères
    upsert_vis(
        "beacon-line-sky", "Ciel — hauteur du Soleil et de la Lune (°)", "line",
        [metric("1", "avg", "sun_elev_deg", "Soleil"),
         metric("3", "avg", "moon_elev_deg", "Lune"),
         hourly("2")],
        params=line_params("Élévation (°)"),
    )

    # --- tables
    upsert_vis(
        "beacon-table-dept", "Départements — cellules et pire situation", "table",
        [metric("1", "cardinality", "cell_id", "Cellules"),
         metric("3", "max", "status_rank", "Pire statut (0 GO · 1 PRUDENCE · 2 NO_GO)"),
         metric("4", "max", "gusts_kmh", "Rafales max (km/h)"),
         metric("5", "min", "visibility_m", "Visibilité min (m)"),
         metric("6", "max", "vigilance_level", "Vigilance max (1-4)"),
         terms("2", "department", 100, "bucket", label="Département")],
    )
    upsert_vis(
        "beacon-table-stars", "Navigation aux étoiles — heures exploitables (nuit noire, ciel dégagé)", "table",
        [count(),
         metric("3", "avg", "stars_visible_n", "Étoiles repères visibles (moy.)"),
         metric("4", "avg", "cloud_pct", "Nuages (%)"),
         metric("5", "avg", "polaris_elev_deg", "Hauteur Polaris (°)"),
         terms("2", "department", 20, "bucket", label="Département")],
        query="sky_navigation_ok : true",
    )

    # --- croisement ARCEP (carte officielle des opérateurs)
    upsert_vis("beacon-metric-arcep", "Zones blanches confirmées par l'ARCEP", "metric",
               [metric("1", "cardinality", "cell_id", "cellules sans aucun opérateur 4G déclaré")],
               query="zone_blanche_arcep : true")
    upsert_vis("beacon-metric-arcep-no", "Zones blanches contredites par l'ARCEP", "metric",
               [metric("1", "cardinality", "cell_id", "cellules où ≥ 1 opérateur déclare la 4G")],
               query="zone_blanche_arcep : false")
    t = terms("2", "arcep_operateurs_4g", 5, "segment", order_by="3", label="Opérateur ARCEP")
    t["params"].update({"missingBucket": True, "missingBucketLabel": "aucun (zone blanche confirmée)"})
    upsert_vis("beacon-pie-arcep", "Opérateurs déclarant la 4G sur nos zones blanches (ARCEP)", "pie",
               [metric("3", "cardinality", "cell_id", "Cellules"), t])

    grid = [
        ("beacon-metric-cells", 0, 0, 12, 6),
        ("beacon-metric-go", 12, 0, 12, 6),
        ("beacon-metric-nogo", 24, 0, 12, 6),
        ("beacon-metric-leo", 36, 0, 12, 6),
        ("beacon-vega-map", 0, 6, 28, 26),
        ("beacon-hist-status", 28, 6, 20, 13),
        ("beacon-pie-reasons", 28, 19, 20, 13),
        ("beacon-line-sat", 0, 32, 24, 12),
        ("beacon-line-sky", 24, 32, 24, 12),
        ("beacon-pie-vigilance", 0, 44, 16, 13),
        ("beacon-table-dept", 16, 44, 32, 13),
        ("beacon-table-stars", 0, 57, 48, 12),
        ("beacon-metric-arcep", 0, 69, 12, 12),
        ("beacon-metric-arcep-no", 12, 69, 12, 12),
        ("beacon-pie-arcep", 24, 69, 24, 12),
    ]
    panels, refs = [], []
    for n, (vid, x, y, w, h) in enumerate(grid, start=1):
        panels.append({
            "version": VERSION,
            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
            "panelIndex": str(n),
            "embeddableConfig": {"enhancements": {}},
            "panelRefName": f"panel_{n}",
        })
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})

    dash = {
        "attributes": {
            "title": "Offgrid Safety — Beacon (zones blanches)",
            "description": "Puis-je sortir et appeler les secours d'ici ? Statut GO / PRUDENCE / NO_GO "
                           "par cellule en zone blanche et par heure de prévision : météo, vigilance, "
                           "satellites d'urgence, nuit, étoiles repères.",
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "version": 1,
            "timeRestore": True,
            "timeFrom": "now-1h",
            "timeTo": "now+24h",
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
