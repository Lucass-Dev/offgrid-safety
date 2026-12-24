#!/usr/bin/env python3
"""Crée / met à jour le dashboard Kibana « Offgrid Safety — ML couverture opérateurs ».

Sources (écrites par les tâches ml_arcep_operateurs → index_ml_arcep) :
    ml-arcep-cells        opérateur recommandé par cellule (dernier run)        → carte
    ml-arcep-predictions  niveau ARCEP réel vs prédit hors-pli (dernier run)    → matrice de confusion, barres
    ml-arcep-metrics      métriques par run / schéma / modèle / pli (is_latest) → tableau, comparaison, évolution
    ml-arcep-importance   importance des features (is_latest)                   → barres
Même mécanique que les autres dashboards (saved objects + Vega, aucun service externe).
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import create_beacon_dashboard as B  # noqa: E402
from create_usage_dashboard import KBN, default_params, req  # noqa: E402

DASH_ID = "offgrid-ml-arcep"
DV_CELLS, DV_PRED, DV_METRICS, DV_IMP = ("ml-arcep-cells", "ml-arcep-predictions", "ml-arcep-metrics",
                                         "ml-arcep-importance")
DATA_VIEWS = {
    DV_CELLS: "ML ARCEP — opérateur recommandé par cellule",
    DV_PRED: "ML ARCEP — niveau réel vs prédit (cellule x opérateur)",
    DV_METRICS: "ML ARCEP — métriques (modèles vs baselines)",
    DV_IMP: "ML ARCEP — importance des features",
}
LEVELS = ["aucune", "limitee", "bonne", "tres_bonne"]
LEVEL_COLORS = {"aucune": "#c0392b", "limitee": "#f39c12", "bonne": "#7fbf7b", "tres_bonne": "#1a9850"}
OP_COLORS = {"Orange": "#ff7900", "SFR": "#e2001a", "Free": "#3d3d3d", "Bouygues": "#009bdc", "aucun": "#b8c2cc"}
MAIN_METRICS = ["f1_macro", "exactitude", "kappa_quadratique", "auc_couvert", "bon_choix_operateur",
                "erreur_niveau_moy"]

INTRO = """**Questions** : dans une zone blanche, quel opérateur a le plus de chances de capter la 4G ? Et **où marcher**
(moins de 75 min) pour capter ?

**Cible** : niveau de couverture 4G publié par l'ARCEP pour chaque opérateur (aucune / limitée / bonne / très bonne),
sur chaque cellule à plus de 5 km de toute antenne 4G. **Features** : antennes ANFR (distance, densité, hauteur par
opérateur) et relief IGN (altitude, horizon, horizon en direction de l'antenne). L'ARCEP n'est jamais une feature.

**Modèles** Spark MLlib (régression logistique, forêt aléatoire) contre 2 **baselines** (classe majoritaire,
paliers de distance). **Validation croisée spatiale** : 5 plis groupés par département ; la validation aléatoire
est affichée pour mesurer l'optimisme d'une évaluation naïve. Les prédictions affichées sont hors-pli
(jamais vues à l'entraînement).

**Où marcher** : le modèle est appliqué aux 144 points IGN à 0,5 – 3 km autour de chaque cellule (relief recalculé
depuis chaque point) ; temps de marche = 4 km/h + 300 m de montée à l'heure. **Évaluation** avec la couverture déclarée
ARCEP : depuis chaque cellule, la méthode désigne une cellule voisine (≤ 5 km) et un opérateur ; succès si l'ARCEP
y déclare la 4G. Comparé à « aller vers l'antenne la plus proche », « monter au voisin le plus haut » et au hasard."""


def ensure_data_views() -> None:
    for dv, name in DATA_VIEWS.items():
        body = {"data_view": {"id": dv, "title": f"{dv}*", "name": name, "timeFieldName": "@timestamp"}}
        try:
            status, _ = req("POST", "/api/data_views/data_view", body)
            print(f"data view {dv}: HTTP {status}")
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="replace")
            if e.code in (400, 409) or "duplicate" in detail.lower() or "already" in detail.lower():
                print(f"data view {dv}: déjà présent")
            else:
                raise


def vis(dv: str, *args, **kwargs) -> None:
    B.DV = dv                                   # upsert_vis référence le data view global de B
    B.upsert_vis(*args, **kwargs)


def grouped(title: str) -> dict:
    """Barres côte à côte (pas empilées) + légende en bas : comparer des valeurs, pas les additionner."""
    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": title}
    p["legendPosition"] = "bottom"
    for sp in p["seriesParams"]:
        sp["mode"] = "normal"
    return p


def last(i: str, field: str, label: str) -> dict:
    return {"id": i, "enabled": True, "type": "top_hits", "schema": "metric",
            "params": {"field": field, "aggregate": "concat", "size": 1, "sortField": "@timestamp",
                       "sortOrder": "desc", "customLabel": label}}


def france_layer() -> list[dict]:
    return [{"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [poly]}}
            for poly in B.FRANCE_POLYGONS]


def operator_map() -> dict:
    return {
        "$schema": "https://vega.github.io/schema/vega/v5.json",
        "padding": 8, "autosize": {"type": "fit", "contains": "padding"}, "background": "#f7f9fb",
        "projections": [{"name": "projection", "type": "mercator", "fit": {"signal": "data('france')"},
                         "size": {"signal": "[width, height]"}}],
        "data": [
            {"name": "france", "values": france_layer()},
            {"name": "cells",
             "url": {"index": DV_CELLS, "%context%": True,
                     "body": {"size": 5000, "_source": ["cell_id", "lat", "lon", "department",
                                                        "operateur_recommande_nom", "niveau_predit",
                                                        "p_couvert", "niveau_reel_choix", "meilleur_niveau_reel",
                                                        "bon_choix", "n_operateurs_couverts_predits"]}},
             "format": {"property": "hits.hits"},
             "transform": [
                 {"type": "formula", "as": "s", "expr": "datum._source"},
                 {"type": "formula", "as": "lat", "expr": "datum.s.lat"},
                 {"type": "formula", "as": "lon", "expr": "datum.s.lon"},
                 {"type": "formula", "as": "op",
                  "expr": "datum.s.niveau_predit === 'aucune' ? 'aucun' : datum.s.operateur_recommande_nom"},
                 {"type": "filter", "expr": "isValid(datum.lat) && isValid(datum.lon)"},
                 {"type": "geopoint", "projection": "projection", "fields": ["lon", "lat"], "as": ["x", "y"]},
             ]},
        ],
        "scales": [{"name": "op", "type": "ordinal", "domain": list(OP_COLORS), "range": list(OP_COLORS.values())}],
        "legends": [{"fill": "op", "title": "Opérateur recommandé", "orient": "top-left"}],
        "marks": [
            {"type": "shape", "from": {"data": "france"},
             "encode": {"update": {"fill": {"value": "#e8edf2"}, "stroke": {"value": "#9aa8b5"},
                                   "strokeWidth": {"value": 0.7}}},
             "transform": [{"type": "geoshape", "projection": "projection"}]},
            {"type": "symbol", "from": {"data": "cells"},
             "encode": {"update": {
                 "x": {"field": "x"}, "y": {"field": "y"}, "size": {"value": 24},
                 "fill": {"scale": "op", "field": "op"}, "fillOpacity": {"value": 0.9},
                 "stroke": {"signal": "datum.s.bon_choix === false ? '#000' : '#fff'"},
                 "strokeWidth": {"signal": "datum.s.bon_choix === false ? 0.9 : 0.3"},
                 "tooltip": {"signal": "{'cellule': datum.s.cell_id, 'département': datum.s.department, "
                                       "'opérateur recommandé': datum.s.operateur_recommande_nom, "
                                       "'niveau prédit': datum.s.niveau_predit, "
                                       "'P(couvert)': format(datum.s.p_couvert, '.0%'), "
                                       "'niveau ARCEP réel de ce choix': datum.s.niveau_reel_choix, "
                                       "'meilleur niveau ARCEP réel': datum.s.meilleur_niveau_reel, "
                                       "'bon choix': datum.s.bon_choix, "
                                       "'opérateurs couverts (prédits)': datum.s.n_operateurs_couverts_predits}"},
             }}},
        ],
    }


def walk_map() -> dict:
    spec = operator_map()
    spec["data"][1]["url"]["body"]["_source"] = [
        "cell_id", "lat", "lon", "marche_lat", "marche_lon", "marche_operateur_nom", "marche_distance_km",
        "marche_direction", "marche_denivele_m", "marche_minutes", "p_couvert_ici", "p_couvert_point",
        "gain_marche", "conseil"]
    spec["data"][1]["url"]["body"]["query"] = {"range": {"gain_marche": {"gte": 0.1}}}
    spec["data"][1]["url"].pop("%context%", None)    # interdit avec body.query (Kibana Vega)
    spec["data"][1]["transform"] = [
        {"type": "formula", "as": "s", "expr": "datum._source"},
        {"type": "formula", "as": "lat", "expr": "datum.s.lat"},
        {"type": "formula", "as": "lon", "expr": "datum.s.lon"},
        {"type": "formula", "as": "lat2", "expr": "datum.s.marche_lat"},
        {"type": "formula", "as": "lon2", "expr": "datum.s.marche_lon"},
        {"type": "formula", "as": "op", "expr": "datum.s.marche_operateur_nom"},
        {"type": "filter", "expr": "isValid(datum.lat) && isValid(datum.lat2)"},
        {"type": "geopoint", "projection": "projection", "fields": ["lon", "lat"], "as": ["x", "y"]},
        {"type": "geopoint", "projection": "projection", "fields": ["lon2", "lat2"], "as": ["x2", "y2"]},
    ]
    tip = {"signal": "{'cellule': datum.s.cell_id, 'conseil': datum.s.conseil, "
                     "'P(capter) ici': format(datum.s.p_couvert_ici, '.0%'), "
                     "'P(capter) au point': format(datum.s.p_couvert_point, '.0%'), "
                     "'marche': format(datum.s.marche_distance_km, '.1f') + ' km ' + datum.s.marche_direction "
                     "+ ', ' + format(datum.s.marche_denivele_m, '+.0f') + ' m, ~' "
                     "+ format(datum.s.marche_minutes, '.0f') + ' min'}"}
    spec["legends"] = [{"fill": "op", "title": "Opérateur à capter", "orient": "top-left"}]
    spec["marks"] = [
        spec["marks"][0],
        {"type": "rule", "from": {"data": "cells"},
         "encode": {"update": {"x": {"field": "x"}, "y": {"field": "y"}, "x2": {"field": "x2"},
                               "y2": {"field": "y2"}, "stroke": {"scale": "op", "field": "op"},
                               "strokeWidth": {"value": 1.6}, "strokeOpacity": {"value": 0.9}}}},
        {"type": "symbol", "from": {"data": "cells"},
         "encode": {"update": {"x": {"field": "x"}, "y": {"field": "y"}, "size": {"value": 10},
                               "fill": {"value": "#555"}, "tooltip": tip}}},
        {"type": "symbol", "from": {"data": "cells"},
         "encode": {"update": {"x": {"field": "x2"}, "y": {"field": "y2"}, "shape": {"value": "triangle-up"},
                               "size": {"signal": "20 + 160 * datum.s.gain_marche"},
                               "fill": {"scale": "op", "field": "op"}, "stroke": {"value": "#000"},
                               "strokeWidth": {"value": 0.4}, "tooltip": tip}}},
    ]
    return spec


def confusion_matrix() -> dict:
    return {
        "$schema": "https://vega.github.io/schema/vega/v5.json",
        "padding": 8, "autosize": {"type": "fit", "contains": "padding"},
        "data": [
            {"name": "raw",
             "url": {"index": DV_PRED, "%context%": True,
                     "body": {"size": 0, "aggs": {"t": {"terms": {"field": "niveau_arcep", "size": 4},
                                                       "aggs": {"p": {"terms": {"field": "niveau_predit",
                                                                                "size": 4}}}}}}},
             "format": {"property": "aggregations.t.buckets"},
             "transform": [
                 {"type": "formula", "as": "row_total", "expr": "datum.doc_count"},
                 {"type": "flatten", "fields": ["p.buckets"], "as": ["c"]},
                 {"type": "formula", "as": "reel", "expr": "datum.key"},
                 {"type": "formula", "as": "predit", "expr": "datum.c.key"},
                 {"type": "formula", "as": "n", "expr": "datum.c.doc_count"},
                 {"type": "formula", "as": "pct", "expr": "datum.n / datum.row_total"},
             ]},
        ],
        "scales": [
            {"name": "x", "type": "band", "domain": LEVELS, "range": "width", "padding": 0.05},
            {"name": "y", "type": "band", "domain": LEVELS, "range": "height", "padding": 0.05},
            {"name": "c", "type": "linear", "domain": [0, 1], "range": ["#f4f6f8", "#1f6fb2"]},
        ],
        "axes": [
            {"orient": "bottom", "scale": "x", "title": "Niveau prédit (hors-pli)"},
            {"orient": "left", "scale": "y", "title": "Niveau ARCEP réel"},
        ],
        "marks": [
            {"type": "rect", "from": {"data": "raw"},
             "encode": {"update": {"x": {"scale": "x", "field": "predit"}, "width": {"scale": "x", "band": 1},
                                   "y": {"scale": "y", "field": "reel"}, "height": {"scale": "y", "band": 1},
                                   "fill": {"scale": "c", "field": "pct"},
                                   "tooltip": {"signal": "{'réel': datum.reel, 'prédit': datum.predit, "
                                                         "'lignes': datum.n, '% de la ligne': format(datum.pct, '.0%')}"}}}},
            {"type": "text", "from": {"data": "raw"},
             "encode": {"update": {"x": {"scale": "x", "field": "predit", "band": 0.5},
                                   "y": {"scale": "y", "field": "reel", "band": 0.5},
                                   "align": {"value": "center"}, "baseline": {"value": "middle"},
                                   "fontSize": {"value": 12},
                                   "fill": {"signal": "datum.pct > 0.5 ? '#fff' : '#222'"},
                                   "text": {"signal": "datum.n + ' (' + format(datum.pct, '.0%') + ')'"}}}},
        ],
    }


def main() -> None:
    ensure_data_views()
    count, terms, metric = B.count, B.terms, B.metric

    vis(DV_METRICS, "ml-intro", "ML — de quoi il s'agit", "markdown", [],
        params={"fontSize": 11, "openLinksInNewTab": False, "markdown": INTRO})

    metric_query = " or ".join(f'"{m}"' for m in MAIN_METRICS)
    vis(DV_METRICS, "ml-table-models", "Modèles vs baselines — validation spatiale (dernier run)", "table",
        [last("3", "value", "Valeur"),
         terms("1", "model", 10, "bucket", order_by="_key", label="Modèle"),
         terms("2", "metric", 10, "bucket", order_by="_key", label="Métrique")],
        query=f'is_latest : true and scheme : "spatial" and fold : "all" and metric : ({metric_query})',
        params={**default_params("table"), "perPage": 30})

    p = grouped("F1 macro")
    vis(DV_METRICS, "ml-bar-f1", "F1 macro — validation spatiale vs aléatoire", "histogram",
        [metric("1", "max", "value", "F1 macro"),
         terms("2", "model", 10, "segment", order_by="1", label="Modèle"),
         terms("3", "scheme", 2, "group", order_by="_key", label="Validation")],
        params=p, query='is_latest : true and fold : "all" and metric : "f1_macro"')

    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Taux"}
    vis(DV_METRICS, "ml-bar-choice", "Bon choix d'opérateur — validation spatiale", "histogram",
        [metric("1", "max", "value", "Bon choix (part des cellules)"),
         terms("2", "model", 10, "segment", order_by="1", label="Modèle")],
        params=p, query='is_latest : true and scheme : "spatial" and fold : "all" and metric : "bon_choix_operateur"')

    p = grouped("F1 macro")
    vis(DV_METRICS, "ml-bar-folds", "Stabilité — F1 macro par pli spatial (meilleur modèle vs baseline distance)",
        "histogram",
        [metric("1", "max", "value", "F1 macro"),
         terms("2", "fold", 5, "segment", order_by="_key", label="Pli (groupe de départements)"),
         terms("3", "model", 4, "group", order_by="_key", label="Modèle")],
        params=p, query='is_latest : true and scheme : "spatial" and metric : "f1_macro" and '
                        'fold : ("0" or "1" or "2" or "3" or "4") and '
                        '(is_best : true or model : "baseline_paliers_distance")')

    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "F1 macro"}
    vis(DV_METRICS, "ml-bar-op", "F1 macro par opérateur (meilleur modèle, spatial)", "histogram",
        [metric("1", "max", "value", "F1 macro"),
         terms("2", "fold", 4, "segment", order_by="_key", label="Opérateur")],
        params=p, query='is_latest : true and is_best : true and metric : "f1_macro" and fold : op_*')

    p = default_params("histogram")
    p["valueAxes"][0]["title"] = {"text": "Importance"}
    vis(DV_IMP, "ml-bar-importance", "Importance des features (meilleur modèle)", "histogram",
        [metric("1", "max", "importance", "Importance"),
         terms("2", "feature", 15, "segment", order_by="1", label="Feature")],
        params=p, query="is_latest : true")

    vis(DV_CELLS, "ml-vega-map", "Carte — opérateur recommandé (contour noir = mauvais choix)", "vega", [],
        params={"spec": json.dumps(operator_map())})
    vis(DV_CELLS, "ml-vega-walk", "Où marcher pour capter ? (gain ≥ 10 points ; triangle = point à atteindre)",
        "vega", [], params={"spec": json.dumps(walk_map())})
    p = grouped("Taux de succès")
    p["valueAxes"][0]["scale"] = {"type": "linear", "mode": "normal", "setYExtents": True, "min": 0, "max": 1}
    vis(DV_METRICS, "ml-bar-walk", "Conseil de déplacement — succès selon l'ARCEP (voisins ≤ 5 km)", "histogram",
        [metric("1", "max", "value", "Succès"),
         terms("2", "model", 10, "segment", order_by="1", label="Méthode"),
         terms("3", "metric", 2, "group", order_by="_key", label="Cas")],
        params=p, query='is_latest : true and scheme : "voisins" and '
                        'metric : ("succes_deplacement" or "succes_deplacement_sans_reseau_ici")')
    vis(DV_PRED, "ml-vega-confusion", "Matrice de confusion — niveau réel vs prédit (hors-pli)", "vega", [],
        params={"spec": json.dumps(confusion_matrix())})

    for vid, field, title in (("ml-bar-real", "niveau_arcep", "Niveaux ARCEP réels par opérateur"),
                              ("ml-bar-pred", "niveau_predit", "Niveaux prédits par opérateur (hors-pli)")):
        p = default_params("histogram")
        p["valueAxes"][0]["title"] = {"text": "Cellules"}
        for s in p["seriesParams"]:
            s["mode"] = "stacked"
        vis(DV_PRED, vid, title, "histogram",
            [count(), terms("2", "operator_name", 4, "segment", order_by="_key", label="Opérateur"),
             terms("3", field, 4, "group", order_by="_key", label="Niveau")],
            params=p, ui_state={"vis": {"colors": LEVEL_COLORS}})

    p = B.line_params("F1 macro")
    vis(DV_METRICS, "ml-line-runs", "Évolution par run — F1 macro spatial", "line",
        [metric("1", "max", "value", "F1 macro"),
         {"id": "2", "enabled": True, "type": "date_histogram", "schema": "segment",
          "params": {"field": "@timestamp", "interval": "d", "min_doc_count": 1, "extended_bounds": {}}},
         terms("3", "model", 4, "group", order_by="_key", label="Modèle")],
        params=p, query='scheme : "spatial" and fold : "all" and metric : "f1_macro"')

    grid = [
        ("ml-intro", 0, 0, 20, 18),
        ("ml-table-models", 20, 0, 28, 18),
        ("ml-vega-map", 0, 18, 24, 26),
        ("ml-vega-walk", 24, 18, 24, 26),
        ("ml-bar-walk", 0, 44, 16, 13),
        ("ml-vega-confusion", 16, 44, 16, 13),
        ("ml-bar-importance", 32, 44, 16, 13),
        ("ml-bar-f1", 0, 57, 16, 12),
        ("ml-bar-choice", 16, 57, 16, 12),
        ("ml-bar-folds", 32, 57, 16, 12),
        ("ml-bar-real", 0, 69, 16, 12),
        ("ml-bar-pred", 16, 69, 16, 12),
        ("ml-bar-op", 32, 69, 16, 12),
        ("ml-line-runs", 0, 81, 48, 10),
    ]
    panels, refs = [], []
    for n, (vid, x, y, w, h) in enumerate(grid, start=1):
        panels.append({"version": B.VERSION, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                       "panelIndex": str(n), "embeddableConfig": {"enhancements": {}},
                       "panelRefName": f"panel_{n}"})
        refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})

    dash = {
        "attributes": {
            "title": "Offgrid Safety — ML couverture opérateurs",
            "description": "Prédiction du niveau de couverture 4G ARCEP par opérateur sur les zones blanches "
                           "(Spark MLlib, validation croisée spatiale par département, baselines).",
            "hits": 0,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "hidePanelTitles": False}),
            "version": 1,
            "timeRestore": True,
            "timeFrom": "now-30d",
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
