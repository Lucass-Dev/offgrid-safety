"""
Ingestion IGN altimétrie (Géoplateforme) -> couche raw du data lake.

But : pour chaque cellule, l'altitude du centre et du terrain autour (36 directions x 9 distances),
pour calculer ensuite le MASQUE D'HORIZON : la hauteur minimale (en degrés) qu'un satellite ou une
étoile doit dépasser dans chaque direction pour ne pas être caché par le relief.

Écrit :
    raw/ign/altimetrie/<timestamp_pipeline>/batch_<nnn>.json.gz
    raw/ign/altimetrie/<timestamp_pipeline>/_manifest.json

Le relief ne change pas : on lance ce script UNE fois (ou quand la liste de cellules change).
Idempotent, reprise après plantage, contrôles qualité.

API : https://data.geopf.fr/altimetrie/1.0/calcul/alti/rest/elevation.json
      sans clé, 5 requêtes/s max, jusqu'à 5 000 points par requête (POST).

Script autonome : aucune dépendance à d'autres fichiers du projet.
Stockage local : LOCAL_DATALAKE (défaut ./datalake). Le push HDFS est géré à part (transfer_hdfs).

Usage :
    python ign.py --step-km 50                   # petit test (France, ~230 cellules)
    python ign.py                                # grille France 10 km (~5 800 cellules)
    python ign.py --cells zones_blanches.csv     # cellules imposées (cell_id,lat,lon)
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import logging
import math
import os
import re
import shutil
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_ign")


# =========================================================================== logs : barre de progression + clé=valeur
BAR_WIDTH = 20


def bar(done: float, total: float, width: int = BAR_WIDTH) -> str:
    """Barre de progression texte, sans tqdm (lisible dans les logs Airflow) : [██████░░░░]  60.0 %"""
    frac = 1.0 if not total else min(max(done / total, 0.0), 1.0)
    full = int(round(frac * width))
    return f"[{'█' * full}{'░' * (width - full)}] {100 * frac:5.1f} %"


def kv(**fields) -> str:
    """Champs clé=valeur, faciles à filtrer dans les logs (grep source=anfr) ; valeurs avec espaces entre guillemets."""
    out = []
    for k, v in fields.items():
        if v is None or v == "":
            continue
        v = f"{v:.2f}".rstrip("0").rstrip(".") if isinstance(v, float) else str(v)
        out.append(f'{k}="{v}"' if " " in v else f"{k}={v}")
    return " ".join(out)


def fmt_s(seconds: float) -> str:
    s = int(seconds)
    return f"{s // 60}m{s % 60:02d}s" if s >= 60 else f"{s}s"


class _StepBar(logging.Filter):
    """Ajoute une barre aux lignes d'étape « [2/4] … » et « (3/8) … » : [2/4] [█████░░░░░]  50.0 % …"""
    RE = re.compile(r"^(\s*)([\[(])(\d+)/(\d+)([\])]) ")

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()                       # message déjà formaté (les « %d/%d » sont remplacés)
        m = self.RE.match(msg)
        if m and "█" not in msg and "░" not in msg:    # pas de double barre
            i, n = int(m.group(3)), int(m.group(4))
            record.msg, record.args = f"{m.group(0)}{bar(i, n, 10)} | " + msg[m.end():], ()
        return True


log.addFilter(_StepBar())


class Progress:
    """Progression sans tqdm, au plus toutes les `every_s` secondes :
    <libellé> [████████░░░░░░░░░░░░]  40.0 % | source=anfr fait=200000 total=518332 unite=lignes debit=3980/s ecoule=51s reste=1m07s
    """

    def __init__(self, label: str, total: float, unit: str, every_s: float = 5.0) -> None:
        self.label, self.total, self.unit, self.every_s = label, max(total, 1), unit, every_s
        self.t0 = self.last = time.monotonic()
        self.done = 0.0

    @staticmethod
    def fmt(seconds: float) -> str:
        return fmt_s(seconds)

    _fmt = fmt

    def update(self, n: float = 1, extra: str = "", force: bool = False) -> None:
        self.done += n
        now = time.monotonic()
        if not force and now - self.last < self.every_s and self.done < self.total:
            return
        self.last = now
        elapsed = now - self.t0
        rate = self.done / elapsed if elapsed > 0 else 0.0
        eta = (self.total - self.done) / rate if rate > 0 else 0.0
        log.info("%s %s | %s", self.label, bar(self.done, self.total),
                 kv(source=API, fait=int(self.done), total=int(self.total), unite=self.unit,
                    debit=f"{rate:.0f}/s", ecoule=fmt_s(elapsed), reste=fmt_s(eta), info=extra))

API_URL = "https://data.geopf.fr/altimetrie/1.0/calcul/alti/rest/elevation.json"
RESOURCE = "ign_rge_alti_wld"      # RGE ALTI (France), complété au-delà par un MNT mondial
NO_DATA = -99999.0                 # valeur renvoyée hors couverture (mer, étranger)
NO_DATA_BELOW = -50.0              # point le plus bas de France ~ -10 m ; en bordure l'IGN interpole avec NO_DATA (ex. -98613, -277) : tout ce qui est < -50 m = hors couverture

N_AZIMUTHS = 36                    # une direction tous les 10°
DISTANCES_KM = [0.25, 0.5, 1, 2, 3, 5, 8, 12, 20]   # plus serré près de l'observateur
POINTS_PER_CELL = 1 + N_AZIMUTHS * len(DISTANCES_KM)  # centre + profils = 325

MAX_POINTS_POST = 5000             # limite IGN par requête
MAX_POINTS_GET = 150               # secours si le POST est refusé (URL limitée)
MIN_INTERVAL_S = 0.25              # 4 req/s (limite : 5 req/s)
MAX_RETRIES = 4
TIMEOUT_S = 90
EARTH_R_M = 6_371_000
REFRACTION_K = 0.13                # réfraction atmosphérique standard
LAYER, API, ENTITY = "raw", "ign", "altimetrie"
UA = {"User-Agent": "offgrid-safety-datalake (ISEP student project)"}


# --------------------------------------------------------------------------- cellules
# Contour simplifié de la France métropolitaine et de la Corse (lon, lat), ~5 km de précision.
# Sert uniquement à ne pas interroger la mer ni les pays voisins (économie d'appels) ;
# le découpage exact aux contours officiels des départements est fait ensuite dans Spark.
FRANCE_POLYGONS = {
    "metropole": [
        (2.55, 51.10), (2.90, 50.70), (3.60, 50.50), (4.20, 50.30), (4.80, 50.15), (4.85, 49.80),
        (5.40, 49.60), (5.90, 49.50), (6.40, 49.47), (7.00, 49.15), (7.60, 49.05), (8.20, 48.97),
        (7.80, 48.60), (7.60, 48.10), (7.55, 47.60), (7.00, 47.45), (6.90, 47.30), (6.45, 46.95),
        (6.10, 46.60), (6.00, 46.40), (6.25, 46.30), (6.80, 46.45), (7.05, 45.95), (6.80, 45.75),
        (7.15, 45.25), (6.65, 45.05), (7.05, 44.70), (6.85, 44.40), (7.70, 44.15), (7.50, 43.78),
        (7.00, 43.50), (6.60, 43.15), (5.90, 43.10), (5.00, 43.35), (4.40, 43.45), (3.50, 43.25),
        (3.05, 42.90), (3.15, 42.45), (2.60, 42.35), (1.80, 42.45), (1.40, 42.60), (0.70, 42.85),
        (0.00, 42.70), (-0.60, 42.80), (-1.40, 43.05), (-1.80, 43.40), (-1.45, 43.60), (-1.20, 44.50),
        (-1.25, 45.50), (-1.20, 46.00), (-2.20, 46.90), (-2.50, 47.30), (-3.40, 47.70), (-4.40, 47.80),
        (-4.80, 48.30), (-4.60, 48.60), (-3.50, 48.85), (-2.70, 48.55), (-1.60, 48.65), (-1.90, 49.70),
        (-1.25, 49.70), (-1.10, 49.35), (0.20, 49.45), (0.15, 49.70), (1.40, 50.10), (1.60, 50.90),
    ],
    "corse": [
        (9.35, 43.02), (9.55, 42.60), (9.55, 42.10), (9.25, 41.40), (9.10, 41.35), (8.75, 41.60),
        (8.60, 41.95), (8.55, 42.35), (8.75, 42.60), (9.00, 42.75),
    ],
}

DEFAULT_STEP_KM = 10.0


@dataclass(frozen=True)
class Cell:
    cell_id: str
    lat: float
    lon: float



def _in_polygon(lon: float, lat: float, poly) -> bool:
    """Test point-dans-polygone (ray casting)."""
    inside, j = False, len(poly) - 1
    for i in range(len(poly)):
        xi, yi = poly[i]; xj, yj = poly[j]
        if (yi > lat) != (yj > lat) and lon < (xj - xi) * (lat - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def _in_france(lon: float, lat: float, tol_deg: float) -> bool:
    """Dans le contour (ou à moins de ~tol_deg du bord, pour ne pas perdre les côtes et frontières)."""
    for dx, dy in ((0, 0), (tol_deg, 0), (-tol_deg, 0), (0, tol_deg), (0, -tol_deg)):
        if any(_in_polygon(lon + dx, lat + dy, p) for p in FRANCE_POLYGONS.values()):
            return True
    return False


def grid_cells(step_km: float = DEFAULT_STEP_KM) -> list[Cell]:
    """Grille régulière (pas en km) sur la France métropolitaine + Corse uniquement."""
    pts = [pt for p in FRANCE_POLYGONS.values() for pt in p]
    lon_min, lon_max = min(p[0] for p in pts), max(p[0] for p in pts)
    lat_min, lat_max = min(p[1] for p in pts), max(p[1] for p in pts)
    tol = 0.5 * step_km / 111.32          # demi-maille de tolérance au bord (côtes, frontières)
    dlat = step_km / 111.32
    cells, lat = [], lat_min
    while lat <= lat_max + 1e-9:
        dlon = step_km / (111.32 * math.cos(math.radians(lat)))
        lon = lon_min
        while lon <= lon_max + 1e-9:
            if _in_france(lon, lat, tol):
                cells.append(Cell(f"{lat:.4f}_{lon:.4f}", round(lat, 4), round(lon, 4)))
            lon += dlon
        lat += dlat
    return cells


def read_cells(path: str) -> list[Cell]:
    with open(path, newline="", encoding="utf-8") as f:
        return [Cell(r["cell_id"], float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)]


# --------------------------------------------------------------------------- stockage
class Storage:
    """Stockage fichier local uniquement (pas de S3 ici)."""

    def __init__(self) -> None:
        self.root = Path(os.getenv("LOCAL_DATALAKE", "datalake"))

    def exists(self, key: str) -> bool:
        return (self.root / key).exists()

    def get_bytes(self, key: str) -> bytes:
        body = (self.root / key).read_bytes()
        return gzip.decompress(body) if key.endswith(".gz") else body

    def get_json(self, key: str):
        return json.loads(self.get_bytes(key))

    def put_bytes(self, key: str, body: bytes, content_type: str = "application/octet-stream") -> int:
        del content_type  # API stable ; inutilisé en local
        if key.endswith(".gz"):
            body = gzip.compress(body, compresslevel=6)
        p = self.root / key
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(body)
        return len(body)

    def put_json(self, key: str, obj) -> int:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return self.put_bytes(key, body, "application/json")

    def delete_prefix(self, prefix: str) -> None:
        shutil.rmtree(self.root / prefix, ignore_errors=True)

    def uri(self, key: str) -> str:
        return str(self.root / key)


# --------------------------------------------------------------------------- géométrie
def destination(lat: float, lon: float, az_deg: float, dist_km: float) -> tuple[float, float]:
    """Point à dist_km de (lat, lon) dans la direction az_deg (0 = nord, 90 = est)."""
    d = dist_km * 1000 / EARTH_R_M
    az, la1, lo1 = map(math.radians, (az_deg, lat, lon))
    la2 = math.asin(math.sin(la1) * math.cos(d) + math.cos(la1) * math.sin(d) * math.cos(az))
    lo2 = lo1 + math.atan2(math.sin(az) * math.sin(d) * math.cos(la1), math.cos(d) - math.sin(la1) * math.sin(la2))
    return round(math.degrees(la2), 6), round(math.degrees(lo2), 6)


def cell_points(c: Cell) -> list[tuple[float, float]]:
    """Centre puis, pour chaque azimut, les points aux DISTANCES_KM."""
    pts = [(c.lat, c.lon)]
    for i in range(N_AZIMUTHS):
        az = i * 360 / N_AZIMUTHS
        pts += [destination(c.lat, c.lon, az, d) for d in DISTANCES_KM]
    return pts


def horizon_mask(center_z: float, profiles: list[list[float | None]], eye_height_m: float = 1.7) -> list[float]:
    """Hauteur de l'horizon (degrés) dans chacune des 36 directions.
    Tient compte de la courbure terrestre et de la réfraction. Utilisé plus tard (Spark)."""
    z0 = center_z + eye_height_m
    mask = []
    for prof in profiles:
        best = 0.0
        for z, dkm in zip(prof, DISTANCES_KM):
            if z is None:
                continue
            d = dkm * 1000
            drop = d * d / (2 * EARTH_R_M) * (1 - REFRACTION_K)
            best = max(best, math.degrees(math.atan2(z - drop - z0, d)))
        mask.append(round(best, 2))
    return mask


def hash_cells(cells: list[Cell]) -> str:
    raw = "|".join(f"{c.cell_id},{c.lat},{c.lon}" for c in cells)
    raw += f"#{N_AZIMUTHS}#{DISTANCES_KM}"          # change si l'échantillonnage change
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


# --------------------------------------------------------------------------- API IGN
class IGNClient:
    def __init__(self) -> None:
        self.s = requests.Session()
        self.s.headers.update(UA)
        self.last = 0.0
        self.use_post = True
        self.requests = 0

    def _throttle(self) -> None:
        self.requests += 1
        wait = MIN_INTERVAL_S - (time.monotonic() - self.last)
        if wait > 0:
            time.sleep(wait)
        self.last = time.monotonic()

    def _call(self, pts: list[tuple[float, float]]) -> list[float]:
        params = {
            "lon": "|".join(f"{lo}" for _, lo in pts),
            "lat": "|".join(f"{la}" for la, _ in pts),
            "resource": RESOURCE,
            "zonly": "true",
        }
        for attempt in range(1, MAX_RETRIES + 1):
            self._throttle()
            try:
                if self.use_post:
                    r = self.s.post(API_URL, json=params, timeout=TIMEOUT_S)
                else:
                    r = self.s.get(API_URL, params=params, timeout=TIMEOUT_S)
            except requests.RequestException as e:
                err = f"réseau : {e}"
            else:
                if r.status_code == 200:
                    z = r.json().get("elevations")
                    if not isinstance(z, list) or len(z) != len(pts):
                        raise ValueError(f"réponse IGN inattendue ({len(z) if isinstance(z, list) else z} valeurs "
                                         f"pour {len(pts)} points)")
                    return [float(v["z"]) if isinstance(v, dict) else float(v) for v in z]
                if self.use_post and r.status_code in (400, 405, 413, 415):
                    raise PostRefused(r.status_code, r.text[:200])
                if r.status_code in (429, 500, 502, 503, 504):
                    err = f"HTTP {r.status_code}"
                else:
                    raise RuntimeError(f"IGN {r.status_code} : {r.text[:300]}")
            wait = 2 ** attempt
            log.warning("tentative %d/%d échouée (%s), nouvel essai dans %ds", attempt, MAX_RETRIES, err, wait)
            time.sleep(wait)
        raise RuntimeError(f"IGN : échec après {MAX_RETRIES} tentatives")

    def elevations(self, pts: list[tuple[float, float]]) -> list[float]:
        """Altitudes pour une liste de points, découpée selon la méthode utilisée."""
        out: list[float] = []
        i = 0
        while i < len(pts):
            size = MAX_POINTS_POST if self.use_post else MAX_POINTS_GET
            chunk = pts[i:i + size]
            try:
                out += self._call(chunk)
                i += len(chunk)
            except PostRefused as e:
                log.warning("POST refusé (HTTP %s : %s) -> bascule en GET par paquets de %d points",
                            e.args[0], e.args[1], MAX_POINTS_GET)
                self.use_post = False
        return out


class PostRefused(Exception):
    pass




# --------------------------------------------------------------------------- run
def run(
    run_date: date | None = None,
    cells: list[Cell] | None = None,
    force: bool = False,
    pipeline_ts: str | None = None,
) -> str:
    run_date = run_date or datetime.now(timezone.utc).date()
    # timestamp de déclenchement du pipeline (ex. 20261209T184100Z)
    ts = pipeline_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    cells = cells or grid_cells()
    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"
    chash = hash_cells(cells)

    if force:
        store.delete_prefix(prefix)
    elif store.exists(manifest_key):
        if store.get_json(manifest_key).get("cells_hash") == chash:
            log.info("déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
            return store.uri(manifest_key)
        log.info("cellules différentes : réingestion")
        store.delete_prefix(prefix)

    cells_per_batch = max(1, MAX_POINTS_POST // POINTS_PER_CELL)          # 15 cellules = 4 875 points
    batches = [cells[i:i + cells_per_batch] for i in range(0, len(cells), cells_per_batch)]
    log.info("[1/3] %d cellules x %d points = %d points | %d lots", len(cells), POINTS_PER_CELL,
             len(cells) * POINTS_PER_CELL, len(batches))

    client = IGNClient()
    files, reused, n_points, n_nodata, t0 = [], 0, 0, 0, time.monotonic()
    zmin, zmax = math.inf, -math.inf
    prog = Progress("[2/3] relief IGN", len(cells) * POINTS_PER_CELL, "points")
    for n, batch in enumerate(batches):
        key = f"{prefix}/batch_{n:03d}.json.gz"
        bhash = hash_cells(batch)
        if store.exists(key):
            old = store.get_json(key)
            if old.get("batch_hash") == bhash and old.get("cells_hash") == chash:
                q = old["quality"]
                n_points += q["points"]; n_nodata += q["no_data"]
                zmin = min(zmin, q["z_min"]); zmax = max(zmax, q["z_max"])
                files.append(key); reused += 1
                prog.update(q["points"], f"lot {n + 1}/{len(batches)} repris")
                continue

        pts = [p for c in batch for p in cell_points(c)]
        z = client.elevations(pts)
        records, b_nodata, bmin, bmax = [], 0, math.inf, -math.inf
        for k, c in enumerate(batch):
            zz = z[k * POINTS_PER_CELL:(k + 1) * POINTS_PER_CELL]
            clean = [None if v < NO_DATA_BELOW else round(v, 1) for v in zz]
            b_nodata += sum(v is None for v in clean)
            valid = [v for v in clean if v is not None]
            if valid:
                bmin, bmax = min(bmin, min(valid)), max(bmax, max(valid))
            prof = clean[1:]
            records.append({
                "cell_id": c.cell_id, "lat": c.lat, "lon": c.lon,
                "center_z": clean[0],
                "profiles": [prof[a * len(DISTANCES_KM):(a + 1) * len(DISTANCES_KM)] for a in range(N_AZIMUTHS)],
            })
        quality = {"points": len(pts), "no_data": b_nodata,
                   "z_min": bmin if bmin != math.inf else None, "z_max": bmax if bmax != -math.inf else None}
        if quality["z_max"] is not None and not (-50 <= quality["z_min"] and quality["z_max"] < 4900):
            raise ValueError(f"lot {n} : altitudes hors plage plausible ({quality['z_min']} / {quality['z_max']} m)")
        store.put_json(key, {
            "source": "ign-altimetrie", "resource": RESOURCE, "endpoint": API_URL,
            "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "cells_hash": chash, "batch_hash": bhash,
            "azimuths_deg": [i * 360 / N_AZIMUTHS for i in range(N_AZIMUTHS)],
            "distances_km": DISTANCES_KM, "quality": quality, "cells": records,
        })
        files.append(key)
        n_points += quality["points"]; n_nodata += b_nodata
        if quality["z_min"] is not None:
            zmin, zmax = min(zmin, quality["z_min"]), max(zmax, quality["z_max"])
        prog.update(len(pts), f"lot {n + 1}/{len(batches)} | {client.requests} requêtes "
                              f"({'POST' if client.use_post else 'GET'}) | hors couverture {n_nodata} pts")

    log.info("[3/3] écriture du manifeste (%d lots, dont %d repris)", len(files), reused)
    store.put_json(manifest_key, {
        "source": "ign-altimetrie",
        "run_date": run_date.isoformat(),
        "resource": RESOURCE,
        "n_cells": len(cells), "cells_hash": chash,
        "sampling": {"azimuths": N_AZIMUTHS, "distances_km": DISTANCES_KM, "points_per_cell": POINTS_PER_CELL},
        "n_files": len(files), "files": files, "batches_reused": reused,
        "quality": {"points": n_points, "no_data_pct": round(100 * n_nodata / max(1, n_points), 2),
                    "z_min": zmin if zmin != math.inf else None, "z_max": zmax if zmax != -math.inf else None},
        "attribution": "Source : IGN — RGE ALTI (Géoplateforme)",
        "duration_s": round(time.monotonic() - t0, 1),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %.0f s | %d points | hors couverture %.1f %% | altitude %s à %s m | %s",
             time.monotonic() - t0, n_points, 100 * n_nodata / max(1, n_points),
             zmin if zmin != math.inf else "?", zmax if zmax != -math.inf else "?", store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", cellules=len(cells),
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion IGN altimétrie -> raw")
    ap.add_argument("--cells", help="CSV cell_id,lat,lon (ex. zones blanches)")
    ap.add_argument("--step-km", type=float, default=DEFAULT_STEP_KM)
    ap.add_argument("--date", type=date.fromisoformat)
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    cells = read_cells(a.cells) if a.cells else grid_cells(a.step_km)
    run(a.date, cells, a.force)


if __name__ == "__main__":
    main()
