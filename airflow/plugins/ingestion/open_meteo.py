"""
Ingestion Open-Meteo -> couche raw du data lake.

Rôle dans Beacon : « Est-ce que la météo permet d'utiliser les étoiles cette nuit, et est-ce sûr
de sortir ? » (nuages, visibilité, pluie, neige, vent, rafales, température, heure par heure).
Le signal satellite, lui, traverse les nuages : la météo ne décide pas de la connexion.

PRÉCISION — mode hybride (défaut), 2 requêtes par lot :
  - "arome"      : Météo-France AROME (~1,3 km) -> point renvoyé à ~0,6 km du point demandé
                   (8 variables : température, pluie, neige, temps, nuages, nuages bas, vent, rafales)
  - "complement" : best_match, pour visibilité + probabilité de pluie (absentes d'AROME)
  cell_selection=nearest : case de grille la plus proche (le défaut "land" déplace le point
  jusqu'à ~12 km sur les côtes).

CELLULES — par défaut, calculées à partir des antennes ANFR déjà dans le data lake
(raw/anfr/antennes/<dernier timestamp>/4G.jsonl.gz) : grille de 3 km sur la France, on garde
les cellules à plus de 5 km de toute antenne 4G en service (~2 000 cellules -> ~4 100 appels,
~8 min). Pas de fichier figé : les zones blanches suivent l'évolution du réseau.
Il faut donc lancer anfr_antennes.py AVANT (dans le DAG : ANFR -> Open-Meteo).
Autres choix : --grid (grille France complète) ou --cells fichier.csv.

QUOTAS gratuits (non commercial) : 600 appels/min, 5 000/h, 10 000/jour ; 1 point = 1 appel
(<= 10 variables, <= 14 jours). Le script vise 500/min et 4 500/h et refuse un run > 9 000 appels.

ÉCRIT (convention de l'équipe raw/<api>/<entité>/<timestamp_pipeline>/) :
    raw/openmeteo/previsions/<timestamp>/batch_<nnn>.json.gz   réponses brutes, par lot de 100 cellules
    raw/openmeteo/previsions/<timestamp>/_manifest.json         écrit en DERNIER = ingestion complète

GARANTIES : idempotent (même run + mêmes cellules + mêmes réglages = 0 appel), reprise après
plantage (les lots déjà écrits sont gardés), date passée -> API d'archive (backfill), contrôles
qualité par lot (48 h, variables présentes, écart de position) et bilan dans le manifeste.

STOCKAGE : S3 si S3_BUCKET est défini (S3_ENDPOINT_URL pour MinIO), sinon ./datalake
(ou LOCAL_DATALAKE). Script autonome : requests (+ boto3 pour S3).

Usage :
    python open_meteo.py --probe                 # 1 requête de test (2 points), n'écrit rien
    python open_meteo.py                         # zones blanches calculées depuis l'ANFR (~8 min)
    python open_meteo.py --zones-only            # calcule et affiche les zones blanches, sans appel météo
    python open_meteo.py --grid --step-km 50     # petit test France (~256 cellules)
    python open_meteo.py --date 2026-12-01       # backfill (API d'archive)
    python open_meteo.py --mode single           # 1 seul modèle (best_match), 1 appel/point
    python open_meteo.py --force                 # tout réingérer

Attribution obligatoire : « Weather data by Open-Meteo.com (CC BY 4.0) ».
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
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_open_meteo")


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

# =========================================================================== configuration
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"   # même format, dates passées

SOURCES = {
    "hybrid": [
        {"name": "arome", "model": "meteofrance_seamless", "vars": [
            "temperature_2m", "precipitation", "snowfall", "weather_code",
            "cloud_cover", "cloud_cover_low", "wind_speed_10m", "wind_gusts_10m"]},
        {"name": "complement", "model": "best_match", "vars": [
            "precipitation_probability", "visibility"]},
    ],
    "single": [
        {"name": "best_match", "model": "best_match", "vars": [
            "temperature_2m", "precipitation", "precipitation_probability", "snowfall", "weather_code",
            "cloud_cover", "cloud_cover_low", "visibility", "wind_speed_10m", "wind_gusts_10m"]},
    ],
}
DEFAULT_MODE = "hybrid"
CELL_SELECTION = "nearest"
FORECAST_DAYS = 2                 # J et J+1 (la nuit qui vient)
EXPECTED_HOURS = 24 * FORECAST_DAYS
BATCH_SIZE = 100                  # points par requête (multi-coordonnées)

CALLS_PER_MIN = 500               # limite réelle 600
CALLS_PER_HOUR = 4_500            # limite réelle 5 000
MAX_CALLS_PER_RUN = 9_000         # limite réelle 10 000/jour : marge pour les tests
MINUTE_LIMIT_WAIT_S = 65
MAX_RETRIES = 4
TIMEOUT_S = 60
MAX_SNAP_KM = 50.0                # au-delà : point renvoyé aberrant -> erreur

DEFAULT_STEP_KM = 12.0            # --grid en hybride : 4 031 points = 8 062 appels < quota

# Zones blanches calculées depuis l'ANFR
ANFR_PREFIX = "raw/anfr/antennes"
ANFR_FILE = "4G.jsonl.gz"
ANFR_ACTIVE = {"En service", "Techniquement opérationnel"}
ZONE_STEP_KM = 3.0                # maille des cellules
ZONE_MIN_DIST_KM = 5.0            # zone blanche = plus de 5 km de toute antenne 4G en service
ZONE_MAX_SEARCH_KM = 40.0         # distance max calculée (au-delà : notée 40)
LAYER, API, ENTITY = "raw", "openmeteo", "previsions"
TS_RE = re.compile(r"^\d{8}T\d{6}Z$")      # convention de l'équipe : raw/<api>/<entité>/<timestamp>/
USER_AGENT = "offgrid-safety-datalake (ISEP student project)"

def pipeline_timestamp(pipeline_ts: str | None = None) -> str:
    """Dossier du run : timestamp de déclenchement fourni par Airflow (ex. 20261216T053000Z), sinon maintenant."""
    ts = pipeline_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if not TS_RE.match(ts):
        raise ValueError(f"pipeline_ts invalide {ts!r} (attendu AAAAMMJJTHHMMSSZ)")
    return ts


# Contour simplifié France métropolitaine + Corse (lon, lat), ~5 km : évite la mer et l'étranger.
FRANCE_POLYGONS = [
    [(2.55, 51.10), (2.90, 50.70), (3.60, 50.50), (4.15, 50.25), (4.20, 50.00), (4.45, 49.97), (4.70, 50.10), (4.80, 50.17),
     (4.90, 50.15), (4.85, 49.80),
     (5.40, 49.60), (5.90, 49.50), (6.40, 49.47), (7.00, 49.15), (7.60, 49.05), (8.20, 48.97),
     (7.80, 48.60), (7.60, 48.10), (7.55, 47.60), (7.00, 47.45), (6.90, 47.30), (6.45, 46.95),
     (6.10, 46.60), (6.00, 46.40), (6.25, 46.30), (6.80, 46.45), (7.05, 45.95), (6.80, 45.75),
     (7.15, 45.25), (6.65, 45.05), (7.05, 44.70), (6.85, 44.40), (7.70, 44.15), (7.50, 43.78),
     (7.00, 43.50), (6.60, 43.15), (5.90, 43.10), (5.00, 43.35), (4.40, 43.45), (3.50, 43.25),
     (3.05, 42.90), (3.15, 42.45), (2.60, 42.35), (1.80, 42.45), (1.40, 42.60), (0.70, 42.85),
     (0.00, 42.70), (-0.60, 42.80), (-1.40, 43.05), (-1.80, 43.40), (-1.45, 43.60), (-1.20, 44.50),
     (-1.25, 45.50), (-1.20, 46.00), (-2.20, 46.90), (-2.50, 47.30), (-3.40, 47.70), (-4.40, 47.80),
     (-4.80, 48.30), (-4.60, 48.60), (-3.50, 48.85), (-2.70, 48.55), (-1.60, 48.65), (-1.90, 49.70),
     (-1.25, 49.70), (-1.10, 49.35), (0.20, 49.45), (0.15, 49.70), (1.40, 50.10), (1.60, 50.90)],
    [(9.35, 43.02), (9.55, 42.60), (9.55, 42.10), (9.25, 41.40), (9.10, 41.35), (8.75, 41.60),
     (8.60, 41.95), (8.55, 42.35), (8.75, 42.60), (9.00, 42.75)],
]


# =========================================================================== cellules
@dataclass(frozen=True)
class Cell:
    cell_id: str
    lat: float
    lon: float


def _in_polygon(lon: float, lat: float, poly) -> bool:
    inside, j = False, len(poly) - 1
    for i in range(len(poly)):
        xi, yi = poly[i]
        xj, yj = poly[j]
        if (yi > lat) != (yj > lat) and lon < (xj - xi) * (lat - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def _in_france(lon: float, lat: float, tol: float) -> bool:
    """Dans le contour, ou à moins de `tol` degré du bord (côtes et frontières conservées)."""
    return any(_in_polygon(lon + dx, lat + dy, p)
               for dx, dy in ((0, 0), (tol, 0), (-tol, 0), (0, tol), (0, -tol))
               for p in FRANCE_POLYGONS)


def grid_cells(step_km: float = DEFAULT_STEP_KM, strict: bool = False) -> list[Cell]:
    """Grille régulière (pas en km) sur la France métropolitaine + Corse.
    strict=True : uniquement l'intérieur du contour (pas de débord chez les voisins)."""
    pts = [pt for p in FRANCE_POLYGONS for pt in p]
    lon_min, lon_max = min(p[0] for p in pts), max(p[0] for p in pts)
    lat_min, lat_max = min(p[1] for p in pts), max(p[1] for p in pts)
    tol, dlat = (0.0 if strict else 0.5 * step_km / 111.32), step_km / 111.32
    cells, lat = [], lat_min
    while lat <= lat_max + 1e-9:
        dlon, lon = step_km / (111.32 * math.cos(math.radians(lat))), lon_min
        while lon <= lon_max + 1e-9:
            if _in_france(lon, lat, tol):
                cells.append(Cell(f"{lat:.4f}_{lon:.4f}", round(lat, 4), round(lon, 4)))
            lon += dlon
        lat += dlat
    return cells


def france_grid(step_km: float = ZONE_STEP_KM) -> list[Cell]:
    """Cellules dont le centre est réellement en France (contour IGN, voir france_contour.py).
    Même origine et même pas que grid_cells : les cellules communes gardent leur cell_id."""
    try:
        from ingestion import france_contour as fc
    except ImportError:                       # script lancé seul, hors Airflow
        import france_contour as fc
    pts = [pt for p in FRANCE_POLYGONS for pt in p]
    lon0, lat0 = min(p[0] for p in pts), min(p[1] for p in pts)
    west, south, east, north = fc.bbox()
    dlat = step_km / 111.32
    n0 = min(0, math.floor((south - lat0) / dlat))
    rows, lat = [], lat0
    while lat <= north + 1e-9:                # additions successives, comme grid_cells (mêmes arrondis)
        rows.append(lat)
        lat += dlat
    rows = [lat0 + k * dlat for k in range(n0, 0)] + rows
    cells = []
    for lat in rows:
        dlon = step_km / (111.32 * math.cos(math.radians(lat)))
        lons, lon = [lon0 + k * dlon for k in range(min(0, math.floor((west - lon0) / dlon)), 0)], lon0
        while lon <= east + 1e-9:
            lons.append(lon)
            lon += dlon
        cells += [Cell(f"{lat:.4f}_{x:.4f}", round(lat, 4), round(x, 4)) for x in lons if fc.inside(x, lat)]
    return cells


def read_cells(path: str | Path) -> list[Cell]:
    """CSV avec au moins les colonnes cell_id, lat, lon."""
    with open(path, newline="", encoding="utf-8") as f:
        cells = [Cell(r["cell_id"], float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)]
    if not cells:
        raise ValueError(f"{path} : aucune cellule")
    return cells


def fingerprint(*parts) -> str:
    return hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:16]


def cells_fingerprint(cells: list[Cell]) -> str:
    return fingerprint(*(f"{c.cell_id},{c.lat},{c.lon}" for c in cells))


# =========================================================================== stockage
class Storage:
    """S3 (ou MinIO via S3_ENDPOINT_URL) si S3_BUCKET est défini, sinon dossier local."""

    def __init__(self) -> None:
        self.bucket = os.getenv("S3_BUCKET")
        if self.bucket:
            import boto3
            self.s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "eu-west-3"),
                                   endpoint_url=os.getenv("S3_ENDPOINT_URL") or None)
        else:
            self.root = Path(os.getenv("LOCAL_DATALAKE", "datalake"))

    def exists(self, key: str) -> bool:
        if not self.bucket:
            return (self.root / key).exists()
        from botocore.exceptions import ClientError
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def get_json(self, key: str):
        if self.bucket:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        else:
            body = (self.root / key).read_bytes()
        return json.loads(gzip.decompress(body) if key.endswith(".gz") else body)

    def put_json(self, key: str, obj) -> int:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if key.endswith(".gz"):
            body = gzip.compress(body, compresslevel=6)
        if self.bucket:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType="application/json",
                               **({"ContentEncoding": "gzip"} if key.endswith(".gz") else {}))
        else:
            p = self.root / key
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(p.suffix + ".tmp")
            tmp.write_bytes(body)
            tmp.replace(p)                     # écriture atomique : jamais de fichier à moitié écrit
        return len(body)

    def delete_prefix(self, prefix: str) -> None:
        if not self.bucket:
            shutil.rmtree(self.root / prefix, ignore_errors=True)
            return
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix + "/"):
            objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if objs:
                self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": objs})

    def get_bytes(self, key: str) -> bytes:
        if self.bucket:
            return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return (self.root / key).read_bytes()

    def list_dirs(self, prefix: str) -> list[str]:
        """Sous-dossiers directs de `prefix` (ex. les dates d'une entité)."""
        if not self.bucket:
            d = self.root / prefix
            return sorted(p.name for p in d.iterdir() if p.is_dir()) if d.exists() else []
        out = []
        for page in self.s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix + "/", Delimiter="/"):
            out += [c["Prefix"].rstrip("/").rsplit("/", 1)[-1] for c in page.get("CommonPrefixes", [])]
        return sorted(out)

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}" if self.bucket else str(self.root / key)


# =========================================================================== zones blanches (ANFR)
def latest_anfr_snapshot(store: Storage, ts: str) -> str:
    """Dernier dossier ANFR complet (manifeste présent) au plus tard au timestamp du run."""
    for d in reversed(store.list_dirs(ANFR_PREFIX)):
        if TS_RE.match(d) and d <= ts and store.exists(f"{ANFR_PREFIX}/{d}/_manifest.json") \
                and store.exists(f"{ANFR_PREFIX}/{d}/{ANFR_FILE}"):
            return d
    raise FileNotFoundError(
        f"aucune donnée ANFR dans {store.uri(ANFR_PREFIX)} : lancer d'abord anfr_antennes.py "
        f"(ou utiliser --grid / --cells)")


def load_antennas(store: Storage, snapshot: str) -> list[tuple[float, float]]:
    """Supports 4G en service (coordonnées dédoublonnées) d'un instantané ANFR."""
    raw = gzip.decompress(store.get_bytes(f"{ANFR_PREFIX}/{snapshot}/{ANFR_FILE}"))
    seen, n_rows = set(), 0
    for line in raw.splitlines():
        if not line.strip():
            continue
        n_rows += 1
        r = json.loads(line)
        if r.get("statut") not in ANFR_ACTIVE:
            continue
        parts = str(r.get("coordonnees") or "").replace(";", ",").split(",")
        try:
            lat, lon = float(parts[0]), float(parts[1])
        except (ValueError, IndexError):
            continue
        if 41.0 <= lat <= 51.5 and -5.5 <= lon <= 10.0:          # métropole + Corse
            seen.add((round(lat, 5), round(lon, 5)))
    if len(seen) < 10_000:
        raise ValueError(f"ANFR {snapshot} : seulement {len(seen)} supports 4G actifs (attendu > 60 000)")
    log.info("    ANFR %s : %d lignes 4G -> %d supports en service", snapshot, n_rows, len(seen))
    return list(seen)


def zone_cells(store: Storage, ts: str) -> tuple[list[Cell], dict]:
    """Cellules de ZONE_STEP_KM à plus de ZONE_MIN_DIST_KM de toute antenne 4G en service."""
    t0 = time.monotonic()
    snapshot = latest_anfr_snapshot(store, ts)
    antennas = load_antennas(store, snapshot)

    # index spatial : cases de 0,1° -> on ne compare qu'avec les antennes voisines
    bucket: dict[tuple[int, int], list[tuple[float, float]]] = {}
    for lat, lon in antennas:
        bucket.setdefault((int(lat * 10), int(lon * 10)), []).append((lat, lon))

    def nearest_km(lat: float, lon: float) -> float:
        kx = 111.32 * math.cos(math.radians(lat))
        bi, bj, best = int(lat * 10), int(lon * 10), ZONE_MAX_SEARCH_KM
        for ring in range(0, int(ZONE_MAX_SEARCH_KM / 7) + 2):   # 0,1° ≈ 7,8 km (lon) à 11 km (lat)
            if ring * 7.5 - 8 > best:                           # plus aucune case ne peut faire mieux
                break
            for i in range(bi - ring, bi + ring + 1):
                for j in range(bj - ring, bj + ring + 1):
                    if max(abs(i - bi), abs(j - bj)) != ring:
                        continue
                    for a, b in bucket.get((i, j), ()):
                        d = math.hypot((a - lat) * 111.32, (b - lon) * kx)
                        if d < best:
                            best = d
        return best

    grid = france_grid(ZONE_STEP_KM)
    prog = Progress("    calcul zones blanches", len(grid), "cellules")
    cells, dists = [], []
    for k, c in enumerate(grid):
        d = nearest_km(c.lat, c.lon)
        if d > ZONE_MIN_DIST_KM:
            cells.append(c)
            dists.append(d)
        if k % 2000 == 1999:
            prog.update(2000)
    prog.update(len(grid) % 2000)
    if not cells:
        raise ValueError("aucune zone blanche trouvée : données ANFR à vérifier")
    dists.sort()
    info = {"anfr_snapshot": snapshot, "anfr_supports_4g": len(antennas), "grid_cells": len(grid),
            "step_km": ZONE_STEP_KM, "min_dist_km": ZONE_MIN_DIST_KM, "zone_cells": len(cells),
            "zone_pct": round(100 * len(cells) / len(grid), 2),
            "dist_km": {"median": round(dists[len(dists) // 2], 1), "max": round(dists[-1], 1)},
            "duration_s": round(time.monotonic() - t0, 1)}
    log.info("    zones blanches : %d / %d cellules (%.1f %% du territoire) | distance médiane %.1f km, "
             "max %.1f km | %.0f s", len(cells), len(grid), info["zone_pct"], info["dist_km"]["median"],
             info["dist_km"]["max"], info["duration_s"])
    return cells, info


# =========================================================================== quotas et progression
def call_weight(n_points: int, n_vars: int, historical: bool) -> float:
    """Appels comptés par Open-Meteo : x(nb variables / 10) au-delà de 10, x(jours / 14) au-delà de 14."""
    days = 1.0 if historical else max(1.0, FORECAST_DAYS / 14)
    return n_points * max(1.0, n_vars / 10) * days


class RateLimiter:
    """Fenêtres glissantes d'1 min et d'1 h : on attend avant d'envoyer si un budget serait dépassé."""

    def __init__(self, per_min: float, per_hour: float) -> None:
        self.limits = ((60.0, per_min), (3600.0, per_hour))
        self.events: list[tuple[float, float]] = []

    def acquire(self, weight: float) -> None:
        while True:
            now = time.monotonic()
            self.events = [(t, w) for t, w in self.events if now - t < 3600.0]
            delay = 0.0
            for window, limit in self.limits:
                inside = [(t, w) for t, w in self.events if now - t < window]
                excess = sum(w for _, w in inside) + weight - limit
                freed = 0.0
                for t, w in inside:            # attendre que les plus anciens appels sortent de la fenêtre
                    if excess <= 0:
                        break
                    freed += w
                    if freed >= excess:
                        delay = max(delay, window - (now - t) + 0.5)
                        break
            if delay <= 0:
                self.events.append((now, weight))
                return
            if delay >= 5:
                log.info("    pause quota : %.0f s (budget %s)", delay,
                         "horaire" if delay > 70 else "par minute")
            time.sleep(delay)




# =========================================================================== API
def build_params(cells: list[Cell], src: dict, run_date: date, historical: bool) -> dict:
    params = {
        "latitude": ",".join(f"{c.lat}" for c in cells),
        "longitude": ",".join(f"{c.lon}" for c in cells),
        "hourly": ",".join(src["vars"]),
        "models": src["model"],
        "cell_selection": CELL_SELECTION,
        "timezone": "GMT",                 # tout en UTC
        "wind_speed_unit": "kmh",
    }
    if historical:
        params["start_date"] = run_date.isoformat()
        params["end_date"] = (run_date + timedelta(days=FORECAST_DAYS - 1)).isoformat()
    else:
        params["forecast_days"] = FORECAST_DAYS
    return params


def _reason(r: requests.Response) -> str:
    try:
        return str(r.json().get("reason", ""))
    except ValueError:
        return r.text[:200]


def fetch(session: requests.Session, url: str, params: dict) -> list[dict]:
    """GET avec nouvel essai sur 429 minute / 5xx / réseau ; échec net sur quota horaire ou journalier."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(url, params=params, timeout=TIMEOUT_S)
        except requests.RequestException as e:
            err, wait = f"réseau : {type(e).__name__}", 2 ** attempt
        else:
            if r.status_code == 200:
                data = r.json()
                return data if isinstance(data, list) else [data]       # 1 point -> objet seul
            reason = _reason(r)
            if r.status_code == 429:
                if any(w in reason.lower() for w in ("hourly", "daily")):
                    raise RuntimeError(f"Open-Meteo : quota dépassé ({reason}). Les lots écrits seront "
                                       f"repris au prochain lancement.")
                err, wait = f"HTTP 429 ({reason or 'limite minute'})", MINUTE_LIMIT_WAIT_S
            elif r.status_code >= 500:
                err, wait = f"HTTP {r.status_code}", 2 ** attempt
            else:
                raise RuntimeError(f"Open-Meteo HTTP {r.status_code} : {reason}")
        if attempt == MAX_RETRIES:
            break
        log.warning("    tentative %d/%d échouée (%s), nouvel essai dans %d s", attempt, MAX_RETRIES, err, wait)
        time.sleep(wait)
    raise RuntimeError(f"Open-Meteo : échec après {MAX_RETRIES} tentatives ({err})")


# =========================================================================== qualité
def check_batch(cells: list[Cell], results: list[dict], src: dict, n: int) -> dict:
    """Vérifie une réponse avant écriture et renvoie ses statistiques. Lève ValueError si inutilisable."""
    name = src["name"]
    if len(results) != len(cells):
        raise ValueError(f"lot {n} [{name}] : {len(results)} réponses pour {len(cells)} points")
    st = {"snap_km_max": 0.0, "vars": {v: {"n": 0, "null": 0, "min": None, "max": None} for v in src["vars"]}}
    for c, r in zip(cells, results):
        if r.get("error"):
            raise ValueError(f"lot {n} [{name}] {c.cell_id} : {r.get('reason')}")
        snap = math.hypot((r["latitude"] - c.lat) * 111.32,
                          (r["longitude"] - c.lon) * 111.32 * math.cos(math.radians(c.lat)))
        if snap > MAX_SNAP_KM:
            raise ValueError(f"lot {n} [{name}] {c.cell_id} : point renvoyé à {snap:.0f} km")
        st["snap_km_max"] = round(max(st["snap_km_max"], snap), 2)
        h = r.get("hourly") or {}
        if len(h.get("time", [])) != EXPECTED_HOURS:
            raise ValueError(f"lot {n} [{name}] {c.cell_id} : {len(h.get('time', []))} h au lieu de {EXPECTED_HOURS}")
        for v in src["vars"]:
            if v not in h:
                raise ValueError(f"lot {n} [{name}] {c.cell_id} : variable {v} absente")
            vals = [x for x in h[v] if x is not None]
            s = st["vars"][v]
            s["n"] += len(h[v])
            s["null"] += len(h[v]) - len(vals)
            if vals:
                s["min"] = min(vals) if s["min"] is None else min(s["min"], min(vals))
                s["max"] = max(vals) if s["max"] is None else max(s["max"], max(vals))
    return st


def merge_stats(acc: dict, new: dict) -> None:
    acc["snap_km_max"] = max(acc.get("snap_km_max", 0.0), new["snap_km_max"])
    for v, s in new["vars"].items():
        a = acc.setdefault("vars", {}).setdefault(v, {"n": 0, "null": 0, "min": None, "max": None})
        a["n"] += s["n"]
        a["null"] += s["null"]
        for k, f in (("min", min), ("max", max)):
            if s[k] is not None:
                a[k] = s[k] if a[k] is None else f(a[k], s[k])


# =========================================================================== run
def run(run_date: date | None = None, cells: list[Cell] | None = None, force: bool = False,
        mode: str = DEFAULT_MODE, pipeline_ts: str | None = None) -> str:
    """Point d'entrée (CLI et tâche Airflow). Retourne l'emplacement du manifeste."""
    t0 = time.monotonic()
    today = datetime.now(timezone.utc).date()
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    historical = run_date < today
    sources = SOURCES[mode]
    store = Storage()
    zones = None
    if cells is None:
        log.info("[0/4] zones blanches à partir des antennes ANFR")
        cells, zones = zone_cells(store, ts)
        origin = f"zones blanches ANFR {zones['anfr_snapshot']}"
    else:
        origin = "cellules fournies"
    url = ARCHIVE_URL if historical else FORECAST_URL
    total_calls = sum(call_weight(len(cells), len(s["vars"]), historical) for s in sources)

    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"
    run_fp = fingerprint(cells_fingerprint(cells), mode, CELL_SELECTION, json.dumps(sources), historical)

    log.info("[1/4] %s | %s | %d cellules | mode %s (%s) | API %s",
             run_date, origin, len(cells), mode, " + ".join(s["model"] for s in sources),
             "archive" if historical else "prévision")
    if total_calls > MAX_CALLS_PER_RUN:
        raise ValueError(f"{total_calls:.0f} appels > {MAX_CALLS_PER_RUN} autorisés par run : "
                         f"moins de cellules (--step-km plus grand) ou --mode single")

    if force:
        log.info("    --force : suppression de %s", store.uri(prefix))
        store.delete_prefix(prefix)
    elif store.exists(manifest_key):
        if store.get_json(manifest_key).get("run_fingerprint") == run_fp:
            log.info("    déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
            return store.uri(manifest_key)
        log.info("    cellules ou réglages différents du run précédent : réingestion")
        store.delete_prefix(prefix)

    batches = [cells[i:i + BATCH_SIZE] for i in range(0, len(cells), BATCH_SIZE)]
    hours_needed = total_calls / CALLS_PER_HOUR
    est = total_calls / CALLS_PER_MIN * 60 if total_calls <= CALLS_PER_HOUR else hours_needed * 3600
    log.info("[2/4] %d lots x %d requête(s) | ~%.0f appels | durée estimée ~%s",
             len(batches), len(sources), total_calls, Progress.fmt(est))

    limiter = RateLimiter(CALLS_PER_MIN, CALLS_PER_HOUR)
    prog = Progress("    progression", len(cells), "cellules")
    stats: dict[str, dict] = {s["name"]: {} for s in sources}
    files, reused, written = [], 0, 0

    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"})
        for n, batch in enumerate(batches):
            key = f"{prefix}/batch_{n:03d}.json.gz"
            batch_fp = fingerprint(run_fp, cells_fingerprint(batch))

            if store.exists(key):                        # reprise après un run interrompu
                old = store.get_json(key)
                if old.get("batch_fingerprint") == batch_fp:
                    for name, st in old["stats"].items():
                        merge_stats(stats[name], st)
                    files.append(key)
                    reused += 1
                    prog.update(len(batch), f"lot {n + 1}/{len(batches)} repris")
                    continue

            responses, batch_stats = {}, {}
            for src in sources:
                limiter.acquire(call_weight(len(batch), len(src["vars"]), historical))
                res = fetch(session, url, build_params(batch, src, run_date, historical))
                batch_stats[src["name"]] = check_batch(batch, res, src, n)
                responses[src["name"]] = res
            for name, st in batch_stats.items():
                merge_stats(stats[name], st)

            written += store.put_json(key, {
                "source": "open-meteo", "endpoint": url, "run_date": run_date.isoformat(),
                "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "run_fingerprint": run_fp, "batch_fingerprint": batch_fp,
                "sources": sources, "stats": batch_stats,
                "cells": [{"cell_id": c.cell_id, "lat": c.lat, "lon": c.lon,
                           "responses": {name: responses[name][k] for name in responses}}
                          for k, c in enumerate(batch)],
            })
            files.append(key)
            prog.update(len(batch), f"lot {n + 1}/{len(batches)}")

    log.info("[3/4] contrôles qualité")
    quality, worst = {}, ("-", 0.0)
    for name, st in stats.items():
        null_pct = {v: round(100 * s["null"] / s["n"], 2) if s["n"] else None for v, s in st["vars"].items()}
        quality[name] = {"snap_km_max": st["snap_km_max"], "null_pct": null_pct,
                         "min": {v: s["min"] for v, s in st["vars"].items()},
                         "max": {v: s["max"] for v, s in st["vars"].items()}}
        for v, pct in null_pct.items():
            if (pct or 0) >= worst[1]:
                worst = (f"{name}.{v}", pct or 0)
        log.info("    %-10s écart max %.1f km | manquants max %.1f %%", name, st["snap_km_max"],
                 max((p or 0) for p in null_pct.values()))

    log.info("[4/4] écriture du manifeste")
    store.put_json(manifest_key, {
        "source": "open-meteo", "run_date": run_date.isoformat(), "pipeline_ts": ts,
        "api": "archive" if historical else "forecast", "endpoint": url,
        "mode": mode, "sources": sources, "cell_selection": CELL_SELECTION,
        "cells_origin": origin, "zones": zones, "n_cells": len(cells), "run_fingerprint": run_fp,
        "n_files": len(files), "files": files, "batches_reused": reused,
        "calls": total_calls, "bytes_written": written, "quality": quality,
        "duration_s": round(time.monotonic() - t0, 1),
        "attribution": "Weather data by Open-Meteo.com (CC BY 4.0)",
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %s | %d lots (%d repris) | %.1f Mo | manquants max : %s %.1f %% | %s",
             Progress.fmt(time.monotonic() - t0), len(files), reused, written / 1e6, worst[0], worst[1],
             store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, cellules=len(cells), lots=len(files), repris=reused,
                                             appels=int(total_calls), mo=round(written / 1e6, 1), manquants_max_pct=worst[1],
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def probe(mode: str = DEFAULT_MODE) -> None:
    """1 requête par source sur 2 points (Chamonix, Ajaccio) : vérifie l'API, n'écrit rien."""
    cells = [Cell("chamonix", 45.9237, 6.8694), Cell("ajaccio", 41.9192, 8.7386)]
    with requests.Session() as session:
        session.headers["User-Agent"] = USER_AGENT
        for src in SOURCES[mode]:
            res = fetch(session, FORECAST_URL, build_params(cells, src, date.today(), False))
            st = check_batch(cells, res, src, 0)
            log.info("%-10s (%s) OK | écart max %.2f km | 1re heure à Chamonix : %s", src["name"], src["model"],
                     st["snap_km_max"], {v: res[0]["hourly"][v][0] for v in src["vars"]})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion Open-Meteo -> raw/openmeteo/previsions/")
    ap.add_argument("--probe", action="store_true", help="1 requête de test, n'écrit rien")
    ap.add_argument("--date", type=date.fromisoformat, help="date du run (défaut : aujourd'hui UTC)")
    ap.add_argument("--cells", help="CSV cell_id,lat,lon (défaut : zones blanches calculées depuis l'ANFR)")
    ap.add_argument("--zones-only", action="store_true", help="calcule les zones blanches, sans appel météo")
    ap.add_argument("--grid", action="store_true", help="grille France au lieu des zones blanches")
    ap.add_argument("--step-km", type=float, default=DEFAULT_STEP_KM, help="pas de la grille (avec --grid)")
    ap.add_argument("--mode", choices=list(SOURCES), default=DEFAULT_MODE)
    ap.add_argument("--force", action="store_true", help="tout réingérer")
    a = ap.parse_args()

    if a.probe:
        probe(a.mode)
        return
    if a.zones_only:
        cells, _ = zone_cells(Storage(), pipeline_timestamp())
        for c in cells[:5]:
            log.info("    exemple : %s", c)
        return
    cells = read_cells(a.cells) if a.cells else grid_cells(a.step_km) if a.grid else None
    run(a.date, cells, a.force, a.mode)


if __name__ == "__main__":
    main()
