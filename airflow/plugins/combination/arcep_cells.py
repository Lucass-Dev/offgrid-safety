"""
Combination ARCEP × zones blanches : la carte officielle confirme-t-elle nos zones blanches ?

Entrées :
    formatted/openmeteo/previsions      cellules zone blanche (calculées depuis l'ANFR : > 5 km de toute antenne 4G)
    raw/arcep/couverture/<ts>/4G_data   couverture théorique 4G des 4 opérateurs (GeoPackage .7z, Lambert-93,
                             1 multipolygone par département et par niveau de couverture)

Sortie : hdfs://…/datalake/usage/arcep/cells_coverage (Delta, partition ingest_ts, overwrite idempotent)
    cell_id, lat, lon, cov_OF, cov_SFR0, cov_FREE, cov_BOUY (niveau ARCEP ou null),
    operateurs_4g (liste), n_operateurs_4g, zone_blanche_arcep (aucun opérateur ne déclare la 4G)

Méthode (sans Spark pour la géométrie, la donnée est petite côté points) :
    1. lat/lon → Lambert-93 (projection conique conforme, formules IGN, GRS80)
    2. pour chaque fichier opérateur : décompression 7z dans /tmp, lecture SQLite/GeoPackage
    3. pour chaque multipolygone (département x niveau) : points dans son emprise (index sur les
       points), puis test point-dans-polygone vectorisé (shapely 2, géométrie « préparée »)
    4. fichier décompressé supprimé aussitôt (≈ 0,9 Go par opérateur)

Dépendances : py7zr, shapely (requirements.txt).
"""
from __future__ import annotations

import glob
import logging
import math
import os
import shutil
import sqlite3
import struct
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("combine_arcep_cells")

LAYER_FMT, LAYER_USAGE, LAYER_RAW = "formatted", "usage", "raw"
OPERATORS = ["OF", "SFR0", "FREE", "BOUY"]
OP_NAMES = {"OF": "Orange", "SFR0": "SFR", "FREE": "Free", "BOUY": "Bouygues"}
LEVEL_RANK = {"TBC": 3, "BC": 2, "CL": 1}          # très bonne / bonne / couverture limitée


def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


# ------------------------------------------------------------------ Lambert-93 (EPSG:2154)
_A, _E = 6378137.0, 0.0818191910428158
_L0, _P0, _P1, _P2 = math.radians(3.0), math.radians(46.5), math.radians(44.0), math.radians(49.0)
_X0, _Y0 = 700000.0, 6600000.0


def _m(p):
    return math.cos(p) / math.sqrt(1 - (_E * math.sin(p)) ** 2)


def _t(p):
    es = _E * math.sin(p)
    return math.tan(math.pi / 4 - p / 2) / ((1 - es) / (1 + es)) ** (_E / 2)


_N = (math.log(_m(_P1)) - math.log(_m(_P2))) / (math.log(_t(_P1)) - math.log(_t(_P2)))
_F = _m(_P1) / (_N * _t(_P1) ** _N)
_R0 = _A * _F * _t(_P0) ** _N


def to_lambert93(lat: float, lon: float) -> tuple[float, float]:
    rho = _A * _F * _t(math.radians(lat)) ** _N
    th = _N * (math.radians(lon) - _L0)
    return _X0 + rho * math.sin(th), _Y0 + _R0 - rho * math.cos(th)


# ------------------------------------------------------------------ GeoPackage
def gpkg_wkb(blob: bytes) -> bytes:
    """Retire l'en-tête GeoPackage (« GP », version, flags, srs_id, enveloppe) → WKB standard."""
    if blob[:2] != b"GP":
        raise ValueError("géométrie GeoPackage invalide")
    flags = blob[3]
    env = {0: 0, 1: 32, 2: 48, 3: 48, 4: 64}[(flags >> 1) & 0x07]
    return blob[8 + env:]


def find_archives(run_ts: str) -> tuple[str, list[Path]]:
    """Archives 4G_data du trimestre : datalake local du conteneur, sinon téléchargées depuis HDFS."""
    root = Path(os.getenv("LOCAL_DATALAKE", "datalake")) / LAYER_RAW / "arcep" / "couverture"
    parts = sorted(p.name for p in root.glob("*") if p.is_dir()) if root.is_dir() else []
    parts = [p for p in parts if p <= run_ts] or parts
    for part in reversed(parts):
        files = sorted((root / part / "4G_data").glob("*.gpkg.7z"))
        if files:
            return part, files

    from formatting.common import TS_RE
    from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client

    base = os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE).rstrip("/")
    client = hdfs_client()
    dirs = sorted(d for d in client.list(f"{base}/{LAYER_RAW}/arcep/couverture") if TS_RE.match(d))
    dirs = [d for d in dirs if d <= run_ts] or dirs
    if not dirs:
        raise RuntimeError("ARCEP : aucune archive 4G_data (local ni HDFS)")
    part = dirs[-1]
    dst = Path(tempfile.gettempdir()) / "arcep_raw" / part
    dst.mkdir(parents=True, exist_ok=True)
    out = []
    for name in client.list(f"{base}/{LAYER_RAW}/arcep/couverture/{part}/4G_data"):
        if name.endswith(".gpkg.7z"):
            client.download(f"{base}/{LAYER_RAW}/arcep/couverture/{part}/4G_data/{name}", str(dst / name), overwrite=True)
            out.append(dst / name)
    return part, sorted(out)


def operator_of(path: Path) -> str:
    return next((op for op in OPERATORS if f"_{op}_" in path.name), path.name)


def cover_operator(archive: Path, xs, ys) -> tuple[list[str | None], dict]:
    """Niveau ARCEP (meilleur) pour chaque point, ou None si non couvert."""
    import numpy as np
    import py7zr
    import shapely

    work = Path(tempfile.mkdtemp(prefix="arcep_"))
    t0 = time.time()
    try:
        with py7zr.SevenZipFile(archive) as z:
            z.extractall(work)
        gpkg = next(iter(glob.glob(str(work / "**" / "*.gpkg"), recursive=True)))
        con = sqlite3.connect(gpkg)
        table = con.execute("select table_name from gpkg_contents where data_type='features'").fetchone()[0]
        geom_col = con.execute("select column_name from gpkg_geometry_columns where table_name=?", (table,)).fetchone()[0]
        best = np.zeros(len(xs), dtype=np.int8)
        level_of = {v: k for k, v in LEVEL_RANK.items()}
        n_geoms = 0
        for fid, blob, niveau in con.execute(f'select fid, "{geom_col}", niveau from "{table}"'):
            rank = LEVEL_RANK.get(str(niveau).upper(), 1)
            env = struct.unpack("<4d" if blob[3] & 1 else ">4d", blob[8:40]) if (blob[3] >> 1) & 7 else None
            if env is not None:                      # emprise minx, maxx, miny, maxy
                cand = np.nonzero((xs >= env[0]) & (xs <= env[1]) & (ys >= env[2]) & (ys <= env[3])
                                  & (best < rank))[0]
                if cand.size == 0:
                    continue
            else:
                cand = np.nonzero(best < rank)[0]
            g = shapely.from_wkb(gpkg_wkb(blob))
            n_geoms += 1
            if n_geoms == 1:
                bx = g.bounds
                if not (0 < bx[0] < 1.4e6 and 5.9e6 < bx[1] < 7.2e6):
                    raise RuntimeError(f"ARCEP {archive.name} : coordonnées hors Lambert-93 {bx}")
            shapely.prepare(g)
            inside = shapely.contains_xy(g, xs[cand], ys[cand])
            best[cand[inside]] = rank
        con.close()
        out = [level_of.get(int(r)) for r in best]
        return out, {"geometries_testees": n_geoms, "couverts": int((best > 0).sum()),
                     "duree_s": round(time.time() - t0, 1)}
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ------------------------------------------------------------------ run
def run(ingest_ts: str, spark: SparkSession | None = None, datalake_uri: str | None = None) -> dict:
    import numpy as np

    t0 = time.time()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    dest = f"{root}/{LAYER_USAGE}/arcep/cells_coverage"
    own = spark is None
    spark = spark or build_spark(app_name="combine-arcep-cells")
    try:
        om = spark.read.format("delta").load(f"{root}/{LAYER_FMT}/openmeteo/previsions")
        parts = sorted(r[0] for r in om.select("ingest_ts").distinct().collect())
        part = ([p for p in parts if p <= ingest_ts] or parts)[-1]
        cells = [(r["cell_id"], r["lat"], r["lon"]) for r in
                 om.where(F.col("ingest_ts") == part).select("cell_id", "lat", "lon").distinct().collect()]
        xy = [to_lambert93(lat, lon) for _, lat, lon in cells]
        xs = np.array([p[0] for p in xy])
        ys = np.array([p[1] for p in xy])
        arcep_part, archives = find_archives(ingest_ts)
        log.info("[1/%d] %s cellules + archives | %s", len(archives) + 2, bar(0, 1, 10),
                 kv(cellules=len(cells), partition_openmeteo=part, partition_arcep=arcep_part,
                    archives=len(archives)))

        cov: dict[str, list] = {}
        for i, a in enumerate(archives, start=2):
            op = operator_of(a)
            cov[op], st = cover_operator(a, xs, ys)
            log.info("[%d/%d] %s %s | %s", i, len(archives) + 2, bar(i - 1, len(archives) + 1, 10),
                     OP_NAMES.get(op, op), kv(operateur=op, cellules_couvertes=st["couverts"],
                                               pct=f"{100 * st['couverts'] / max(1, len(cells)):.1f}",
                                               polygones=st["geometries_testees"], duree=f"{st['duree_s']}s"))

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        rows = []
        for k, (cid, lat, lon) in enumerate(cells):
            levels = {op: cov.get(op, [None] * len(cells))[k] for op in OPERATORS}
            ops = [op for op in OPERATORS if levels[op]]
            rows.append((cid, float(lat), float(lon), levels["OF"], levels["SFR0"], levels["FREE"],
                         levels["BOUY"], ops, len(ops), len(ops) == 0, arcep_part, ingest_ts, now))
        df = spark.createDataFrame(
            rows,
            "cell_id string, lat double, lon double, cov_OF string, cov_SFR0 string, cov_FREE string, "
            "cov_BOUY string, operateurs_4g array<string>, n_operateurs_4g int, zone_blanche_arcep boolean, "
            "arcep_partition string, ingest_ts string, combined_at string",
        )
        (df.write.format("delta").mode("overwrite").option("replaceWhere", f"ingest_ts = '{ingest_ts}'")
         .partitionBy("ingest_ts").save(dest))
        confirmed = sum(1 for r in rows if r[9])
        log.info("bilan %s | %s", bar(1, 1),
                 kv(source="arcep_cells", statut="ok", run=ingest_ts, cellules=len(rows),
                    zones_blanches_confirmees=confirmed, pct_confirmees=f"{100 * confirmed / max(1, len(rows)):.1f}",
                    **{f"couvert_{op}": sum(1 for r in rows if op in r[7]) for op in OPERATORS},
                    destination=dest, duree=f"{time.time() - t0:.0f}s"))
        return {"destination": dest, "cells": len(rows), "confirmed_white": confirmed,
                "arcep_partition": arcep_part}
    finally:
        if own:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Couverture ARCEP 4G des cellules zone blanche")
    ap.add_argument("ingest_ts")
    log.info("terminé : %s", run(ap.parse_args().ingest_ts))


if __name__ == "__main__":
    main()
