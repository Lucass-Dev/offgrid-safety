"""
Indexation ML ARCEP par opérateur → Elasticsearch (dashboard « Offgrid Safety — ML couverture opérateurs »).

Lecture  : hdfs://…/datalake/usage/ml/arcep_operateurs/{cells,predictions,metrics,importance} (partition ingest_ts)
Écriture :
    ml-arcep-cells        1 doc / cellule (dernier run) : opérateur recommandé, où marcher     _id = cell_id
    ml-arcep-predictions  1 doc / cellule x opérateur (dernier run) : réel / prédit hors-pli    _id = cell_id:opérateur
    ml-arcep-metrics      historique : run x schéma x modèle x pli x métrique                   _id = run:…
    ml-arcep-importance   historique : run x feature                                            _id = run:modèle:feature
Les deux premiers index ne gardent que le dernier run (les docs d'un run plus ancien sont supprimés) :
la carte et la matrice de confusion reflètent toujours le modèle courant. Ré-indexer un run est idempotent.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json
from ml import arcep_operateurs as ML
from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("index_ml_arcep")

KW, DBL, INT, BOOL, DATE = ({"type": "keyword"}, {"type": "double"}, {"type": "integer"},
                            {"type": "boolean"}, {"type": "date"})
COMMON = {"@timestamp": DATE, "ingest_ts": KW, "model": KW, "trained_at": DATE, "indexed_at": DATE,
          "is_latest": BOOL}
INDICES = {
    "cells": ("ml-arcep-cells", {
        **COMMON, "cell_id": KW, "location": {"type": "geo_point"}, "lat": DBL, "lon": DBL, "department": KW,
        "operateur_recommande": KW, "operateur_recommande_nom": KW, "niveau_predit": KW,
        "niveau_attendu": DBL, "p_couvert": DBL, "niveau_reel_choix": KW, "meilleur_niveau_reel": KW,
        "bon_choix": BOOL, "n_operateurs_couverts_predits": INT, "n_operateurs_couverts_reels": INT,
        "marche_location": {"type": "geo_point"}, "marche_operateur": KW, "marche_operateur_nom": KW,
        "marche_lat": DBL, "marche_lon": DBL, "marche_altitude_m": DBL, "marche_distance_km": DBL,
        "marche_direction": KW, "marche_cap_deg": DBL, "marche_denivele_m": DBL, "marche_minutes": DBL,
        "p_couvert_ici": DBL, "p_couvert_point": DBL, "gain_marche": DBL, "conseil": {"type": "text"},
    }, "ML ARCEP — opérateur recommandé et où marcher pour capter, par cellule"),
    "predictions": ("ml-arcep-predictions", {
        **COMMON, "cell_id": KW, "location": {"type": "geo_point"}, "lat": DBL, "lon": DBL, "department": KW,
        "operator": KW, "operator_name": KW, "niveau_arcep": KW, "y_true": INT, "y_pred": INT,
        "niveau_predit": KW, **{f"proba_{lv}": DBL for lv in ML.LEVELS}, "p_couvert": DBL,
        "niveau_attendu": DBL, "correct": BOOL, "d_op_km": DBL, "horizon_to_op_deg": DBL, "op_rank": DBL,
    }, "ML ARCEP — niveau réel vs prédit (cellule x opérateur)"),
    "metrics": ("ml-arcep-metrics", {
        **COMMON, "scheme": KW, "is_baseline": BOOL, "is_best": BOOL, "fold": KW, "metric": KW, "value": DBL,
    }, "ML ARCEP — métriques (modèles vs baselines)"),
    "importance": ("ml-arcep-importance", {
        **COMMON, "feature": KW, "importance": DBL, "rank": INT, "median": DBL,
    }, "ML ARCEP — importance des features"),
}
LATEST_ONLY = {"cells", "predictions"}        # les autres gardent l'historique, avec is_latest


def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


def run_time(ingest_ts: str) -> str:
    return datetime.strptime(ingest_ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()


def doc_id(table: str, r: dict, ts: str) -> str:
    if table == "cells":
        return r["cell_id"]
    if table == "predictions":
        return f"{r['cell_id']}:{r['operator']}"
    if table == "metrics":
        return f"{ts}:{r['scheme']}:{r['model']}:{r['fold']}:{r['metric']}"
    return f"{ts}:{r['model']}:{r['feature']}"


def ensure_template(es: str, index: str, props: dict) -> None:
    http_json("PUT", f"{es}/_index_template/{index}", {
        "index_patterns": [f"{index}*"], "priority": 300,
        "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                     "mappings": {"properties": props}},
    })


def run(ingest_ts: str, spark: SparkSession | None = None, datalake_uri: str | None = None) -> dict:
    t0 = time.time()
    es = es_url()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    src = f"{root}/{ML.LAYER_USAGE}/{ML.OUT}"
    own = spark is None
    spark = spark or build_spark(app_name="index-ml-arcep")
    indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ts_iso = run_time(ingest_ts)
    out = {}
    try:
        for n, (table, (index, props, title)) in enumerate(INDICES.items(), start=1):
            ensure_template(es, index, props)
            df = spark.read.format(ML.FMT).load(f"{src}/{table}").where(F.col("ingest_ts") == ingest_ts)
            docs = []
            for row in df.collect():
                r = row.asDict()
                d = {k: r.get(k) for k in props if k in r}
                d.update({"@timestamp": ts_iso, "ingest_ts": ingest_ts, "indexed_at": indexed_at,
                          "is_latest": True})
                if "location" in props and r.get("lat") is not None:
                    d["location"] = {"lat": float(r["lat"]), "lon": float(r["lon"])}
                if "marche_location" in props and r.get("marche_lat") is not None:
                    d["marche_location"] = {"lat": float(r["marche_lat"]), "lon": float(r["marche_lon"])}
                docs.append((doc_id(table, r, ingest_ts), d))
            if not docs:
                raise RuntimeError(f"index ml : aucune ligne {table} pour ingest_ts={ingest_ts} ({src})")
            sent = bulk_index(es, index, docs, chunk=2000)
            removed = 0
            if table in LATEST_ONLY:              # la carte ne montre que le modèle du dernier run
                res = http_json("POST", f"{es}/{index}/_delete_by_query?conflicts=proceed&refresh=true", {
                    "query": {"bool": {"must_not": {"term": {"ingest_ts": ingest_ts}}}}})
                removed = int(res.get("deleted", 0))
            else:                                 # historique conservé : seul ce run reste « dernier »
                res = http_json("POST", f"{es}/{index}/_update_by_query?conflicts=proceed&refresh=true", {
                    "script": {"source": "ctx._source.is_latest = false", "lang": "painless"},
                    "query": {"bool": {"must": {"term": {"is_latest": True}},
                                       "must_not": {"term": {"ingest_ts": ingest_ts}}}}})
                removed = int(res.get("updated", 0))
            http_json("POST", f"{es}/{index}/_refresh")
            ensure_data_view(title=title, index_pattern=f"{index}*", data_view_id=index, name=title)
            out[index] = sent
            log.info("[%d/%d] %s %s | %s", n, len(INDICES), bar(n, len(INDICES), 10), table,
                     kv(index=index, docs=sent, anciens_runs=removed))
        log.info("bilan %s | %s", bar(1, 1), kv(source="ml_arcep", statut="ok", run=ingest_ts,
                                                 docs=sum(out.values()), duree=f"{time.time() - t0:.0f}s"))
        return {"source": src, "ingest_ts": ingest_ts, "docs_indexed": out}
    finally:
        if own:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Index usage/ml/arcep_operateurs → Elasticsearch ml-arcep-*")
    ap.add_argument("ingest_ts")
    log.info("terminé : %s", run(ap.parse_args().ingest_ts))


if __name__ == "__main__":
    main()
