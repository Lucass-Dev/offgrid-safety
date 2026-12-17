"""
Indexation usage Beacon → Elasticsearch beacon-cells (sujet Step 2.4).

Lecture  : hdfs://…/datalake/usage/beacon/cells_hourly (partition ingest_ts)
Écriture : index ES beacon-cells, 1 doc / cellule / heure de prévision

    _id        = <cell_id>:<heure UTC>   → un nouveau run écrase la prévision de la même heure
                                            (pas de doublon, idempotent)
    @timestamp = heure de prévision (ts_utc) → le sélecteur de temps Kibana choisit l'heure
    location   = geo_point → carte Kibana (couleur = status)

Kibana data view : beacon-cells (time field @timestamp).
Réutilise les helpers communs indexing/es_client.py (bulk, data view).
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json
from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("index_beacon")

LAYER_USAGE = "usage"
API = "beacon"
ENTITY = "cells_hourly"
INDEX_NAME = "beacon-cells"
CHUNK = 2000

KW, DBL, INT, BOOL, DATE = (
    {"type": "keyword"}, {"type": "double"}, {"type": "integer"}, {"type": "boolean"}, {"type": "date"},
)
PROPS = {
    "@timestamp": DATE,
    "ingest_ts": KW,
    "cell_id": KW,
    "location": {"type": "geo_point"},
    "lat": DBL, "lon": DBL, "elevation_m": DBL,
    "department": KW, "dist_support_km": DBL,
    "hour_offset": INT,
    "status": KW, "status_rank": INT, "reasons": KW, "meteo_status": KW,
    "temperature_c": DBL, "precip_mm": DBL, "precip_prob_pct": INT, "wind_kmh": DBL,
    "gusts_kmh": DBL, "cloud_pct": INT, "visibility_m": DBL, "weather_code": INT,
    "vigilance_level": INT, "vigilance_color": KW,
    "sun_elev_deg": DBL, "is_night": BOOL, "is_dark": BOOL,
    "moon_elev_deg": DBL, "moon_illum_pct": DBL,
    "sat_link": BOOL, "sat_leo_visible": INT, "sat_globalstar_visible": INT,
    "sat_iridium_visible": INT, "sat_geo_visible": INT,
    "leo_best_elev_deg": DBL, "geo_best_elev_deg": DBL, "geo_best_name": KW,
    "polaris_elev_deg": DBL, "polaris_az_deg": DBL,
    "stars_visible_n": INT, "stars_reperes": {"type": "text", "fields": {"kw": {"type": "keyword", "ignore_above": 256}}},
    "sky_navigation_ok": BOOL,
    "arcep_operateurs_4g": KW, "arcep_n_operateurs_4g": INT, "zone_blanche_arcep": BOOL,
    "combined_at": DATE, "indexed_at": DATE,
}
STATUS_RANK = {"GO": 0, "PRUDENCE": 1, "NO_GO": 2}   # tri / couleur sur la carte


def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


def ensure_template(es: str) -> None:
    http_json(
        "PUT",
        f"{es}/_index_template/{INDEX_NAME}",
        {
            "index_patterns": [f"{INDEX_NAME}*"],
            "priority": 300,
            "template": {
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": {"properties": PROPS},
            },
        },
    )


def to_doc(r: dict, indexed_at: str) -> tuple[str, dict]:
    ts = r["ts_utc"]
    ts_iso = ts.replace(tzinfo=timezone.utc).isoformat() if hasattr(ts, "isoformat") else str(ts)
    doc = {k: r.get(k) for k in PROPS if k in r}
    doc.update(
        {
            "@timestamp": ts_iso,
            "status_rank": STATUS_RANK.get(r.get("status"), None),
            "reasons": list(r.get("reasons") or []),
            "arcep_operateurs_4g": list(r.get("arcep_operateurs_4g") or []),
            "indexed_at": indexed_at,
        }
    )
    if r.get("lat") is not None and r.get("lon") is not None:
        doc["location"] = {"lat": float(r["lat"]), "lon": float(r["lon"])}
    return f"{r['cell_id']}:{ts_iso}", doc


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    t0 = time.time()
    es = es_url()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    src = f"{root}/{LAYER_USAGE}/{API}/{ENTITY}"
    ensure_template(es)
    log.info("[1/3] %s template | %s", bar(0, 3, 10), kv(index=INDEX_NAME, es=es))

    own_spark = spark is None
    spark = spark or build_spark(app_name="index-beacon")
    try:
        usage = spark.read.format("delta").load(src).where(F.col("ingest_ts") == ingest_ts)
        total = usage.count()
        if total == 0:
            raise RuntimeError(f"index beacon : aucune ligne usage pour ingest_ts={ingest_ts} ({src})")
        log.info("[2/3] %s lecture Delta | %s", bar(1, 3, 10), kv(lignes=total, source=src))

        indexed_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        sent, batch = 0, []
        for row in usage.toLocalIterator():
            r = row.asDict(recursive=True)
            if not r.get("cell_id"):
                continue
            batch.append(to_doc(r, indexed_at))
            if len(batch) >= CHUNK:
                sent += bulk_index(es, INDEX_NAME, batch, chunk=CHUNK)
                batch = []
                log.info("    progression %s | %s", bar(sent, total),
                         kv(source=API, fait=sent, total=total, unite="docs",
                            ecoule=f"{time.time() - t0:.0f}s"))
        if batch:
            sent += bulk_index(es, INDEX_NAME, batch, chunk=CHUNK)

        http_json("POST", f"{es}/{INDEX_NAME}/_refresh")
        count = http_json("GET", f"{es}/{INDEX_NAME}/_count").get("count")
        ensure_data_view(
            title="Beacon — cellules zone blanche (heure)",
            index_pattern=f"{INDEX_NAME}*",
            data_view_id=INDEX_NAME,
            name="Beacon — cellules zone blanche (heure)",
        )
        log.info("[3/3] %s bulk + data view | %s", bar(2, 3, 10), kv(envoyes=sent, index_total=count))
        log.info(
            "bilan %s | %s",
            bar(1, 1),
            kv(source=API, statut="ok", run=ingest_ts, docs=sent, index=INDEX_NAME,
               index_total=count, duree=f"{time.time() - t0:.0f}s"),
        )
        return {"source": src, "index": INDEX_NAME, "ingest_ts": ingest_ts,
                "docs_indexed": sent, "index_count": count}
    finally:
        if own_spark:
            spark.stop()



def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Index usage/beacon/cells_hourly → Elasticsearch beacon-cells")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261217T110433Z)")
    a = ap.parse_args()
    log.info("terminé : %s", run(ingest_ts=a.ingest_ts))


if __name__ == "__main__":
    main()
