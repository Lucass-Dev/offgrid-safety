"""
Export des runs Beacon pour le site web.

Lecture  : usage/beacon/cells_hourly, usage/arcep/cells_coverage, usage/ml/arcep_operateurs,
           formatted/celestrak/orbites, formatted/vigilance/cartes, formatted/ign/altimetrie (Delta, HDFS) ; contrôles qualité (Elasticsearch)
Écriture : usage/web/runs/<run>.json, lu par le service « web » (http://localhost:8088)

Dans le DAG : tâche export_site, à la fin de chaque run.
À la main (conteneur airflow, depuis /opt/airflow/plugins) :
    python -m export.web_runs                          # dernier run
    python -m export.web_runs --run 20261222T070000Z
    python -m export.web_runs --local /tmp/beacon_runs # écrit aussi une copie locale

Pour un ancien run, chaque source de référence est prise à la dernière partition <= run.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import urllib.request
from collections import Counter

from pyspark.sql import functions as F

from ingestion.ign_altimetrie import horizon_mask
from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client
from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("export_site")
FMT = "delta"
CODE = {"GO": "G", "PRUDENCE": "P", "NO_GO": "N"}
WALK = ["marche_operateur_nom", "marche_distance_km", "marche_direction", "marche_denivele_m", "marche_minutes",
        "p_couvert_ici", "p_couvert_point", "marche_lat", "marche_lon"]
METRICS = {"spatial": ["f1_macro", "auc_couvert", "bon_choix_operateur"],
           "voisins": ["succes_deplacement_sans_reseau_ici", "cellules_evaluees_sans_reseau_ici"]}


def partitions(df) -> list[str]:
    return sorted(r[0] for r in df.select("ingest_ts").distinct().collect() if r[0])


def at_or_before(spark, path: str, ts: str, exact: bool = False):
    """Dernière partition <= ts (ou exactement ts), None si la table ou la partition manque."""
    try:
        df = spark.read.format(FMT).load(f"{hdfs_datalake_uri().rstrip('/')}/{path}")
        ok = [p for p in partitions(df) if (p == ts if exact else p <= ts)]
    except Exception as exc:
        log.warning("%s illisible : %s", path, str(exc)[:200])
        return None
    return df.where(F.col("ingest_ts") == ok[-1]) if ok else None


def rnd(v, n):
    return round(v, n) if isinstance(v, float) else v


def ml_block(spark, run: str) -> tuple[dict, dict]:
    """→ (scores du modèle, conseil de marche par cellule) du MÊME run, vides si le ML n'a pas tourné."""
    root = "usage/ml/arcep_operateurs"
    m, c, imp = (at_or_before(spark, f"{root}/{t}", run, exact=True) for t in ("metrics", "cells", "importance"))
    if m is None or c is None:
        return {}, {}
    ml = {"cells": c.count()}
    for r in m.where(F.col("fold") == "all").collect():
        if r["metric"] in METRICS.get(r["scheme"], []):
            ml.setdefault(r["metric"], {})[r["model"]] = round(r["value"], 4)
        if r["is_best"]:
            ml["best"] = r["model"]
    if imp is not None:
        ml["top"] = [r["feature"] for r in imp.orderBy("rank").limit(3).collect()]
    walk = {r["cell_id"]: [rnd(r[k], 4 if k.endswith(("lat", "lon")) else 2) for k in WALK]
            for r in c.collect() if r["marche_operateur_nom"]}
    return ml, walk


def horizons(spark, run: str) -> dict:
    """→ {cell_id: hauteur de l'horizon en degrés dans 36 directions (0° = nord)}, relief IGN jusqu'à 20 km."""
    df = at_or_before(spark, "formatted/ign/altimetrie", run)
    if df is None:
        return {}
    return {r["cell_id"]: [round(v) for v in horizon_mask(r["center_z"], r["profiles"])]
            for r in df.select("cell_id", "center_z", "profiles").collect()
            if r["center_z"] is not None and r["profiles"]}


def quality(run: str) -> list[list]:
    es = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
    body = {"query": {"term": {"run": run}}, "_source": ["source", "check", "status", "value"]}
    try:
        req = urllib.request.Request(f"{es}/data-quality/_search?size=500", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"}, method="POST")
        hits = json.loads(urllib.request.urlopen(req, timeout=30).read())["hits"]["hits"]
        return [[h["_source"].get(k) for k in ("source", "check", "status", "value")] for h in hits]
    except Exception as exc:
        log.warning("contrôles qualité non exportés : %s", exc)
        return []


def build(spark, run: str) -> dict:
    df = at_or_before(spark, "usage/beacon/cells_hourly", run, exact=True)
    if df is None:
        raise RuntimeError(f"export : run {run} absent de usage/beacon/cells_hourly")
    rows = df.select("cell_id", "lat", "lon", "elevation_m", "department", "arcep_n_operateurs_4g", "ts_utc",
                     "status", "sat_leo_visible", "gusts_kmh", "reasons", "sun_elev_deg", "vigilance_level").collect()
    ml, walk = ml_block(spark, run)
    relief = horizons(spark, run)
    hours = sorted({r["ts_utc"] for r in rows})
    hidx = {h: i for i, h in enumerate(hours)}
    cells, sun = {}, [[] for _ in hours]
    vig_run: dict[str, int] = {}  # couleur la plus grave du département sur les heures du run
    for r in rows:
        c = cells.setdefault(r["cell_id"], {
            "lat": r["lat"], "lon": r["lon"], "z": r["elevation_m"], "d": r["department"],
            "ops": r["arcep_n_operateurs_4g"], "st": ["P"] * len(hours), "leo": [0] * len(hours), "g": 0.0,
            "rs": Counter()})
        i = hidx[r["ts_utc"]]
        c["st"][i] = CODE.get(r["status"], "P")
        c["leo"][i] = min(9, int(r["sat_leo_visible"] or 0))
        c["g"] = max(c["g"], float(r["gusts_kmh"] or 0))
        c["rs"].update(r["reasons"] or [])
        if r["department"] and r["vigilance_level"]:
            vig_run[r["department"]] = max(vig_run.get(r["department"], 0), int(r["vigilance_level"]))
        if r["sun_elev_deg"] is not None:
            sun[i].append(r["sun_elev_deg"])
    out = [[round(c["lat"], 4), round(c["lon"], 4), round(c["z"] or 0), c["d"], c["ops"] or 0, "".join(c["st"]),
            "".join(map(str, c["leo"])), round(c["g"]), c["rs"].most_common(1)[0][0] if c["rs"] else "",
            walk.get(cid), relief.get(cid)] for cid, c in cells.items()]

    sats = []
    df = at_or_before(spark, "formatted/celestrak/orbites", run)
    if df is not None:
        sats = [[r["object_name"], r["group"], r["orbit"], r["mean_motion"], r["eccentricity"], r["inclination"],
                 r["ra_of_asc_node"], r["arg_of_pericenter"], r["mean_anomaly"], r["epoch"]]
                for r in df.collect() if " R/B" not in r["object_name"] and " DEB" not in r["object_name"]]
    vigilance = {}
    df = at_or_before(spark, "formatted/vigilance/cartes", run)
    if df is not None:
        vigilance = {r["domain_id"]: r["m"] for r in
                     df.where((F.col("echeance") == "J") & (F.length("domain_id") <= 2))
                     .groupBy("domain_id").agg(F.max("max_color_id").alias("m")).collect()}
    vigilance.update(vig_run)
    return {"run": run, "hours": [h.isoformat() for h in hours],
            "sun": [round(sum(v) / len(v), 1) if v else None for v in sun], "cells": out, "sats": sats,
            "vigilance": vigilance, "quality": quality(run), "ml": ml}


def run(ingest_ts: str | None = None, local: str | None = None, spark=None) -> dict:
    own = spark is None
    spark = spark or build_spark(app_name="export-site")
    try:
        if ingest_ts is None:
            root = hdfs_datalake_uri().rstrip("/")
            ingest_ts = partitions(spark.read.format(FMT).load(f"{root}/usage/beacon/cells_hourly"))[-1]
        data = build(spark, ingest_ts)
    finally:
        if own:
            spark.stop()
    body = json.dumps(data, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")
    dest = f"{os.getenv('HDFS_BASE', DEFAULT_HDFS_BASE).rstrip('/')}/usage/web/runs/{ingest_ts}.json"
    client = hdfs_client()
    client.makedirs(dest.rsplit("/", 1)[0])
    client.write(dest, data=body, overwrite=True)            # idempotent : un fichier par run
    if local:
        os.makedirs(local, exist_ok=True)
        with open(f"{local}/{ingest_ts}.json", "wb") as f:
            f.write(body)
    info = {"destination": dest, "cells": len(data["cells"]), "hours": len(data["hours"]), "sats": len(data["sats"]),
            "checks": len(data["quality"]), "conseils": sum(c[9] is not None for c in data["cells"]),
            "horizons": sum(c[10] is not None for c in data["cells"]),
            "octets": len(body)}
    log.info("export ok | %s", " ".join(f"{k}={v}" for k, v in info.items()))
    return info


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Export d'un run Beacon pour le site")
    ap.add_argument("--run")
    ap.add_argument("--local")
    a = ap.parse_args()
    run(a.run, a.local)


if __name__ == "__main__":
    main()
