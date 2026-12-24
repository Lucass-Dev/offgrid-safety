"""
ML — niveau de couverture 4G ARCEP par opérateur sur les zones blanches (classification multiclasse).

Question métier : « je pars dans cette zone blanche, quel opérateur a le plus de chances de capter ? »
Pour chaque cellule zone blanche (> 5 km de toute antenne 4G) et chacun des 4 opérateurs, on prédit
le niveau de couverture 4G théorique publié par l'ARCEP, à partir de données physiques publiques
indépendantes de l'ARCEP : antennes ANFR et relief IGN.

    classe 0 aucune   (l'opérateur ne déclare pas la 4G)
           1 limitée  (CL)
           2 bonne    (BC)
           3 très bonne (TBC)

Seules les cellules à terre sont gardées (altitude IGN présente : même masque terre/mer que Beacon).

Entrées (dernière partition <= run) :
    usage/arcep/cells_coverage   cible : cov_OF / cov_SFR0 / cov_FREE / cov_BOUY (combine_arcep_cells)
    formatted/anfr/antennes               supports 2G-5G (opérateur, génération, statut, hauteur, département)
    formatted/ign/altimetrie                profils d'altitude 36 azimuts x 9 distances autour de chaque cellule

Features (1 ligne = 1 cellule x 1 opérateur, ~5 400 lignes) :
    opérateur      distance au support 4G en service le plus proche de cet opérateur, nombre de ses
                   supports 4G à 10 / 20 / 30 km, hauteur du plus proche, hauteur max à 20 km,
                   écart à l'opérateur le plus proche, rang de l'opérateur (1 = le plus proche),
                   relief en direction de son support (angle d'horizon IGN vers l'antenne)
    cellule        tous opérateurs : distance 4G, densité, nombre d'opérateurs à 20 km ;
                   relief IGN : altitude, dénivelé, horizon moyen / max, proéminence
    one-hot        opérateur (OF, SFR0, FREE, BOUY)
    Les colonnes ARCEP ne sont jamais des features (ce serait de la fuite de cible).

Modèles (Spark MLlib) : régression logistique multinomiale, forêt aléatoire (poids de classes équilibrés).
Baselines : classe majoritaire par opérateur ; paliers de distance (classe majoritaire de l'opérateur
dans chaque décile de distance au support le plus proche).

Évaluation :
    validation croisée SPATIALE à 5 plis groupés par département (un département n'est jamais à la fois
    en entraînement et en test → pas de fuite par voisinage) ; la même chose en plis ALÉATOIRES pour
    mesurer l'optimisme d'une validation naïve.
    Métriques : F1 macro (principale), exactitude, F1 pondéré, kappa quadratique (classes ordonnées),
    erreur absolue moyenne de niveau, ROC-AUC « couvert / non couvert », taux de bon choix d'opérateur
    (l'opérateur recommandé a le meilleur niveau ARCEP réel de la cellule).

Sorties (Delta, partition ingest_ts, overwrite idempotent) sous usage/ml/arcep_operateurs/ :
    predictions   cellule x opérateur : niveau réel, niveau prédit hors-pli, probabilités
    cells         cellule : opérateur recommandé, niveau prédit, niveau réel de ce choix, bon choix ?
    metrics       modèle x schéma de validation x métrique (+ valeurs par pli)
    importance    importance des features du meilleur modèle
    model/<run>   pipeline MLlib du meilleur modèle, ré-entraîné sur toutes les cellules
"""
from __future__ import annotations

import logging
import math
import time
from datetime import datetime, timezone

import numpy as np
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("ml_arcep_operateurs")

LAYER_FMT, LAYER_USAGE = "formatted", "usage"
OUT = "ml/arcep_operateurs"
FMT = "delta"                     # format des tables (les tests locaux passent « parquet »)

OPERATORS = ["OF", "SFR0", "FREE", "BOUY"]
OP_NAMES = {"OF": "Orange", "SFR0": "SFR", "FREE": "Free", "BOUY": "Bouygues"}
ANFR_PREFIX = {"OF": "ORANGE", "SFR0": "SFR", "FREE": "FREE", "BOUY": "BOUYGUES"}
ANFR_ACTIVE = ["En service", "Techniquement opérationnel"]
LEVELS = ["aucune", "limitee", "bonne", "tres_bonne"]
ARCEP_TO_Y = {"CL": 1, "BC": 2, "TBC": 3}
K = len(LEVELS)

N_FOLDS = 5
SEED = 42
FAR_KM = 60.0                     # au-delà, plus aucune couverture plausible (plafond des distances)
ANT_WINDOW_KM = 63.0              # fenêtre locale d'antennes autour d'une cellule (FAR_KM + marche)
SECTOR_DEG = 10.0                 # secteurs d'horizon (= pas des azimuts IGN)
CORRIDOR_DEG = 7.5                # demi-largeur du couloir de relief vers l'antenne
MIN_TERRAIN_KM = 0.1
WALK_RINGS_KM = (0.5, 1.0, 2.0, 3.0)   # points IGN candidats « où marcher » (36 azimuts x 4 distances)
WALK_MAX_MIN = 75.0               # temps de marche maximal proposé
WALK_PENALTY = 0.002              # probabilité de couverture « coûtée » par minute de marche
NEIGHBOR_KM = 5.0                 # évaluation : cellules voisines atteignables
EARTH_R_KM = 6371.0088
EYE_M = 1.7
REFRACTION_K = 0.13               # rayon terrestre effectif (réfraction radio standard)

CELL_FEATURES = [
    "d4g_any_km", "n4g_any_10km", "n4g_any_20km", "n_ops_4g_20km",
    "center_z", "z_range", "horizon_mean_deg", "horizon_max_deg", "prominence_m",
]
OP_FEATURES = [
    "d_op_km", "n_op_10km", "n_op_20km", "n_op_30km", "h_op_near_m", "h_op_max_20km",
    "d_op_minus_min_km", "op_rank", "horizon_to_op_deg",
]
ONEHOT = [f"op_{op}" for op in OPERATORS]
FEATURES = OP_FEATURES + CELL_FEATURES + ONEHOT


def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


# ------------------------------------------------------------------ lecture
def latest(df: DataFrame, run_ts: str, name: str) -> DataFrame:
    parts = [r[0] for r in df.select("ingest_ts").distinct().collect() if r[0]]
    ok = sorted(p for p in parts if p <= run_ts) or sorted(parts)
    if not ok:
        raise RuntimeError(f"ml : {name} vide")
    if ok[-1] != run_ts:
        log.info("%s : partition %s (run %s)", name, ok[-1], run_ts)
    return df.where(F.col("ingest_ts") == ok[-1])


def read_table(spark: SparkSession, path: str, run_ts: str, name: str) -> DataFrame:
    return latest(spark.read.format(FMT).load(path), run_ts, name)


def norm_department(d: str | None) -> str | None:
    d = (d or "").strip()
    return d[1:] if len(d) == 3 and d.startswith("0") else (d or None)


# ------------------------------------------------------------------ géométrie
def haversine_km(lat1, lon1, lat2, lon2):
    """lat1/lon1 : (n, 1) ; lat2/lon2 : (m,) → distances (n, m) en km."""
    p1, p2 = np.radians(lat1), np.radians(lat2)
    dphi = p2 - p1
    dl = np.radians(lon2 - lon1)
    a = np.sin(dphi / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(dl / 2) ** 2
    return 2 * EARTH_R_KM * np.arcsin(np.sqrt(np.clip(a, 0, 1)))


def bearing_deg(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(y, x)) + 360) % 360


def destination(lat, lon, az_deg, d_km):
    """Point atteint depuis (lat, lon) en partant au cap az_deg sur d_km (sphère). Vectorisé."""
    p1, l1 = np.radians(lat), np.radians(lon)
    az, dr = np.radians(az_deg), np.asarray(d_km, dtype=float) / EARTH_R_KM
    p2 = np.arcsin(np.sin(p1) * np.cos(dr) + np.cos(p1) * np.sin(dr) * np.cos(az))
    l2 = l1 + np.arctan2(np.sin(az) * np.sin(dr) * np.cos(p1), np.cos(dr) - np.sin(p1) * np.sin(p2))
    return np.degrees(p2), (np.degrees(l2) + 540) % 360 - 180


def bearings(lat1, lon1, lat2, lon2):
    """Caps (degrés) de chaque point 1 (n, 1) vers chaque point 2 (m,) → (n, m)."""
    p1, p2 = np.radians(lat1), np.radians(lat2)
    dl = np.radians(lon2 - lon1)
    y = np.sin(dl) * np.cos(p2)
    x = np.cos(p1) * np.sin(p2) - np.sin(p1) * np.cos(p2) * np.cos(dl)
    return (np.degrees(np.arctan2(y, x)) + 360) % 360


def ang_diff(a, b):
    return np.abs((a - b + 180) % 360 - 180)


def compass(az: float) -> str:
    return ["N", "NE", "E", "SE", "S", "SO", "O", "NO"][int(((az % 360) + 22.5) // 45) % 8]


class Terrain:
    """Nuage de points IGN d'une cellule (centre + 36 azimuts x 9 distances), en coordonnées réelles.
    Permet de calculer le relief vu depuis N'IMPORTE QUEL point proche, pas seulement le centre."""

    def __init__(self, lat0, lon0, center_z, profiles, azimuths, distances_km):
        self.lat0, self.lon0 = float(lat0), float(lon0)
        self.z0 = None if center_z is None else float(center_z)
        az = np.repeat(np.asarray(azimuths, dtype=float), len(distances_km))
        dk = np.tile(np.asarray(distances_km, dtype=float), len(azimuths))
        z = np.array([np.nan if v is None else float(v) for prof in profiles for v in prof], dtype=float)
        lat, lon = destination(self.lat0, self.lon0, az, dk)
        self.az, self.dk = az, dk
        self.lat = np.append(lat, self.lat0)
        self.lon = np.append(lon, self.lon0)
        self.z = np.append(z, np.nan if self.z0 is None else self.z0)
        ok = ~np.isnan(self.z)
        self.lat, self.lon, self.z = self.lat[ok], self.lon[ok], self.z[ok]
        self.walk_mask = ok[:-1] & np.isin(dk, WALK_RINGS_KM)       # points IGN atteignables à pied
        self.walk = (lat[self.walk_mask], lon[self.walk_mask], z[self.walk_mask], dk[self.walk_mask],
                     az[self.walk_mask])

    @staticmethod
    def from_row(cell: dict, g: dict | None):
        if not g or g.get("center_z") is None or not g.get("profiles"):
            return None
        try:
            t = Terrain(cell["lat"], cell["lon"], g["center_z"], g["profiles"], g["azimuths_deg"], g["distances_km"])
        except Exception:                               # profil mal formé : relief imputé
            return None
        return t if t.z.size > 10 else None

    def view(self, plat, plon, pz):
        """Depuis m points → (caps, distances km, angles d'élévation °) vers le nuage, (m, n)."""
        B = bearings(plat[:, None], plon[:, None], self.lat, self.lon)
        D = haversine_km(plat[:, None], plon[:, None], self.lat, self.lon)
        drop = (D * 1000.0) ** 2 / (2 * EARTH_R_KM * 1000.0) * (1 - REFRACTION_K)
        A = np.degrees(np.arctan2(self.z[None, :] - drop - (pz[:, None] + EYE_M), np.maximum(D, 1e-6) * 1000.0))
        A = np.where(D > MIN_TERRAIN_KM, A, np.nan)
        return B, D, A


class Antennas:
    """Supports 4G en service par opérateur, triés par latitude pour extraire vite une fenêtre locale."""

    def __init__(self, by_op: dict):
        lat, lon, h, op = [], [], [], []
        for k, o in enumerate(OPERATORS):
            a, b, c = by_op[o]
            lat.append(a); lon.append(b); h.append(c); op.append(np.full(a.size, k))
        lat, lon = np.concatenate(lat), np.concatenate(lon)
        order = np.argsort(lat)
        self.lat, self.lon = lat[order], lon[order]
        self.h = np.nan_to_num(np.concatenate(h)[order], nan=0.0)
        self.op = np.concatenate(op)[order]
        self.count = {o: int(by_op[o][0].size) for o in OPERATORS}

    def window(self, lat: float, lon: float, r_km: float = ANT_WINDOW_KM):
        dlat = r_km / 111.0
        i, j = np.searchsorted(self.lat, [lat - dlat, lat + dlat])
        dlon = r_km / (111.0 * max(0.2, math.cos(math.radians(lat))))
        keep = np.arange(i, j)[np.abs(self.lon[i:j] - lon) <= dlon]
        return self.lat[keep], self.lon[keep], self.h[keep], self.op[keep]


def point_features(plat, plon, pz, terrain: "Terrain | None", ant: Antennas, lat0: float, lon0: float) -> dict:
    """Features de m points (même cellule) → {opérateur: {feature: array(m)}}.
    Identique à l'entraînement (centre de cellule) et à l'inférence (points de marche)."""
    m = plat.size
    alat, alon, ah, aop = ant.window(lat0, lon0)
    D = haversine_km(plat[:, None], plon[:, None], alat, alon) if alat.size else np.full((m, 0), FAR_KM)
    shared = {
        "d4g_any_km": np.minimum(D.min(axis=1), FAR_KM) if alat.size else np.full(m, FAR_KM),
        "n4g_any_10km": (D <= 10).sum(axis=1).astype(float),
        "n4g_any_20km": (D <= 20).sum(axis=1).astype(float),
    }
    per = {}
    for k, op in enumerate(OPERATORS):
        cols = aop == k
        if not cols.any():
            per[op] = {"d": np.full(m, FAR_KM), "n10": np.zeros(m), "n20": np.zeros(m), "n30": np.zeros(m),
                       "h_near": np.zeros(m), "h_max20": np.zeros(m), "tlat": np.full(m, np.nan),
                       "tlon": np.full(m, np.nan)}
            continue
        Do = D[:, cols]
        j = Do.argmin(axis=1)
        d = Do[np.arange(m), j]
        h = ah[cols]
        per[op] = {"d": np.minimum(d, FAR_KM), "n10": (Do <= 10).sum(axis=1).astype(float),
                   "n20": (Do <= 20).sum(axis=1).astype(float), "n30": (Do <= 30).sum(axis=1).astype(float),
                   "h_near": h[j], "h_max20": np.where(Do <= 20, h[None, :], 0.0).max(axis=1),
                   "tlat": alat[cols][j], "tlon": alon[cols][j]}
    shared["n_ops_4g_20km"] = sum((per[op]["n20"] > 0).astype(float) for op in OPERATORS)
    dist = np.stack([per[op]["d"] for op in OPERATORS], axis=1)
    dmin = dist.min(axis=1)
    rank = dist.argsort(axis=1).argsort(axis=1) + 1.0

    nan = np.full(m, np.nan)
    relief = {"center_z": nan.copy(), "z_range": nan.copy(), "horizon_mean_deg": nan.copy(),
              "horizon_max_deg": nan.copy(), "prominence_m": nan.copy()}
    to_op = {op: nan.copy() for op in OPERATORS}
    if terrain is not None and pz is not None and not np.all(np.isnan(pz)):
        B, Dc, A = terrain.view(plat, plon, pz)
        sector = (B // SECTOR_DEG).astype(int)
        hz = np.full((m, int(360 // SECTOR_DEG)), np.nan)
        for s in range(hz.shape[1]):
            v = np.where(sector == s, A, np.nan)
            ok = ~np.all(np.isnan(v), axis=1)
            hz[ok, s] = np.nanmax(v[ok], axis=1)
        with np.errstate(all="ignore"):
            relief["center_z"] = pz.astype(float)
            relief["z_range"] = np.full(m, float(np.ptp(terrain.z)))
            relief["horizon_mean_deg"] = np.nanmean(hz, axis=1)
            relief["horizon_max_deg"] = np.nanmax(hz, axis=1)
            ring = np.where((Dc >= 4) & (Dc <= 6), terrain.z[None, :], np.nan)
            relief["prominence_m"] = pz - np.nanmean(ring, axis=1)
            for op in OPERATORS:
                t = per[op]
                if np.all(np.isnan(t["tlat"])):
                    continue
                az = bearings(plat, plon, t["tlat"], t["tlon"])
                corr = (ang_diff(B, az[:, None]) <= CORRIDOR_DEG) & (Dc < np.maximum(t["d"], 0.3)[:, None])
                v = np.where(corr, A, np.nan)
                ok = ~np.all(np.isnan(v), axis=1)
                to_op[op][ok] = np.nanmax(v[ok], axis=1)
    elif pz is not None:
        relief["center_z"] = np.asarray(pz, dtype=float)

    out = {}
    for k, op in enumerate(OPERATORS):
        t = per[op]
        out[op] = {
            "d_op_km": t["d"], "n_op_10km": t["n10"], "n_op_20km": t["n20"], "n_op_30km": t["n30"],
            "h_op_near_m": t["h_near"], "h_op_max_20km": t["h_max20"], "d_op_minus_min_km": t["d"] - dmin,
            "op_rank": rank[:, k], "horizon_to_op_deg": to_op[op], **shared, **relief,
            **{f"op_{x}": np.full(m, 1.0 if x == op else 0.0) for x in OPERATORS},
        }
    return out


# ------------------------------------------------------------------ features
def anfr_tables(anfr: DataFrame):
    """→ (Antennas : supports 4G en service par opérateur, supports avec département)."""
    op_code = F.lit(None).cast("string")
    for op in OPERATORS:
        op_code = F.when(F.upper(F.trim(F.col("operator"))).startswith(ANFR_PREFIX[op]), F.lit(op)).otherwise(op_code)
    base = anfr.where(F.col("lat").isNotNull() & F.col("lon").isNotNull())
    sites = (
        base.where(F.col("status").isin(ANFR_ACTIVE) & F.upper(F.col("generation")).contains("4"))
        .withColumn("op", op_code).where(F.col("op").isNotNull())
        .groupBy("op", F.round("lat", 4).alias("lat"), F.round("lon", 4).alias("lon"))
        .agg(F.max("antenna_height_m").alias("h"))
        .collect()
    )
    depts = (
        base.where(F.col("department").isNotNull())
        .groupBy(F.round("lat", 3).alias("lat"), F.round("lon", 3).alias("lon"))
        .agg(F.first("department").alias("department"))
        .collect()
    )
    by_op = {}
    for op in OPERATORS:
        rows = [r for r in sites if r["op"] == op]
        by_op[op] = (np.array([r["lat"] for r in rows], dtype=float),
                     np.array([r["lon"] for r in rows], dtype=float),
                     np.array([r["h"] if r["h"] is not None else np.nan for r in rows], dtype=float))
    dep = (np.array([r["lat"] for r in depts], dtype=float), np.array([r["lon"] for r in depts], dtype=float),
           [norm_department(r["department"]) for r in depts])
    return Antennas(by_op), dep


def build_rows(cells: list[dict], ant: Antennas, dep, terrains: dict) -> list[dict]:
    """1 dict par (cellule, opérateur), features calculées au centre de la cellule."""
    if ant.lat.size == 0:
        raise RuntimeError("ml : aucun support 4G en service dans l'ANFR")
    lat = np.array([c["lat"] for c in cells], dtype=float)
    lon = np.array([c["lon"] for c in cells], dtype=float)
    dept = [None] * len(cells)
    if dep[0].size:
        for s in range(0, len(cells), 256):
            Dd = haversine_km(lat[s:s + 256, None], lon[s:s + 256, None], dep[0], dep[1])
            for k, jj in enumerate(Dd.argmin(axis=1)):
                dept[s + k] = dep[2][jj]
    rows = []
    for i, c in enumerate(cells):
        t = terrains.get(c["cell_id"])
        z = np.array([t.z0 if t is not None else np.nan])
        feats = point_features(lat[i:i + 1], lon[i:i + 1], z, t, ant, c["lat"], c["lon"])
        for op in OPERATORS:
            level = c.get(f"cov_{op}")
            y = ARCEP_TO_Y.get(str(level).strip().upper(), 0) if level else 0
            f = {k: (None if np.isnan(v[0]) else float(v[0])) for k, v in feats[op].items()}
            rows.append({"cell_id": c["cell_id"], "lat": float(c["lat"]), "lon": float(c["lon"]),
                         "department": dept[i] or "NA", "operator": op, "niveau_arcep": LEVELS[y],
                         "label": float(y), **f})
    return rows


def impute(rows: list[dict]) -> dict:
    """Médiane pour les features absentes (cellule sans profil IGN). → {feature: médiane}."""
    med = {}
    for f in FEATURES:
        vals = [r[f] for r in rows if r.get(f) is not None and not (isinstance(r[f], float) and math.isnan(r[f]))]
        med[f] = float(np.median(vals)) if vals else 0.0
        for r in rows:
            v = r.get(f)
            if v is None or (isinstance(v, float) and math.isnan(v)):
                r[f] = med[f]
            else:
                r[f] = float(v)
    return med


def assign_folds(rows: list[dict], k: int = N_FOLDS, seed: int = SEED) -> None:
    """fold_spatial : départements répartis en k plis équilibrés ; fold_random : cellules au hasard."""
    rng = np.random.default_rng(seed)
    size = {}
    for r in rows:
        size[r["department"]] = size.get(r["department"], 0) + 1
    depts = list(size)
    rng.shuffle(depts)
    depts.sort(key=lambda d: -size[d])
    load, fold_of = [0] * k, {}
    for d in depts:                                   # glouton : le pli le moins chargé prend le département
        f = int(np.argmin(load))
        fold_of[d] = f
        load[f] += size[d]
    cells = sorted({r["cell_id"] for r in rows})
    perm = rng.permutation(len(cells))
    rand_of = {c: int(perm[i] % k) for i, c in enumerate(cells)}
    for r in rows:
        r["fold_spatial"] = fold_of[r["department"]]
        r["fold_random"] = rand_of[r["cell_id"]]


# ------------------------------------------------------------------ métriques (numpy, exactes)
def confusion(y, p, k: int = K) -> np.ndarray:
    m = np.zeros((k, k), dtype=int)
    for a, b in zip(y, p):
        m[int(a), int(b)] += 1
    return m


def f1_scores(cm: np.ndarray) -> list[float | None]:
    out = []
    for c in range(cm.shape[0]):
        tp, fp, fn = cm[c, c], cm[:, c].sum() - cm[c, c], cm[c, :].sum() - cm[c, c]
        out.append(None if tp + fp + fn == 0 else float(2 * tp / (2 * tp + fp + fn)))
    return out


def roc_auc(y_bin, score) -> float | None:
    y_bin, score = np.asarray(y_bin, dtype=int), np.asarray(score, dtype=float)
    pos, neg = y_bin.sum(), (1 - y_bin).sum()
    if pos == 0 or neg == 0:
        return None
    order = np.argsort(score, kind="mergesort")
    s = score[order]
    ranks = np.empty(len(s))
    i = 0
    while i < len(s):                                 # rangs moyens en cas d'égalité
        j = i
        while j + 1 < len(s) and s[j + 1] == s[i]:
            j += 1
        ranks[i:j + 1] = (i + j) / 2 + 1
        i = j + 1
    r = np.empty(len(s))
    r[order] = ranks
    return float((r[y_bin == 1].sum() - pos * (pos + 1) / 2) / (pos * neg))


def quadratic_kappa(cm: np.ndarray) -> float | None:
    n = cm.sum()
    if n == 0:
        return None
    k = cm.shape[0]
    w = np.array([[(i - j) ** 2 for j in range(k)] for i in range(k)], dtype=float) / (k - 1) ** 2
    expected = np.outer(cm.sum(axis=1), cm.sum(axis=0)) / n
    den = (w * expected).sum()
    return None if den == 0 else float(1 - (w * cm).sum() / den)


def choice_hits(pred: list[dict]) -> tuple[float, int]:
    """Part des cellules où l'opérateur recommandé (niveau attendu max) a le meilleur niveau réel."""
    by_cell: dict[str, list[dict]] = {}
    for r in pred:
        by_cell.setdefault(r["cell_id"], []).append(r)
    hits = n = 0
    for rs in by_cell.values():
        best_true = max(r["y"] for r in rs)
        if best_true == 0:
            continue                                  # aucun opérateur ne couvre : pas de choix à faire
        pick = max(rs, key=lambda r: (r["expected"], -OPERATORS.index(r["operator"])))
        hits += int(pick["y"] == best_true)
        n += 1
    return (hits / n if n else None), n


def evaluate(pred: list[dict]) -> dict:
    y = np.array([r["y"] for r in pred], dtype=int)
    p = np.array([r["pred"] for r in pred], dtype=int)
    cm = confusion(y, p)
    f1 = f1_scores(cm)
    present = [v for v in f1 if v is not None]
    support = cm.sum(axis=1)
    weighted = sum((f1[c] or 0.0) * support[c] for c in range(K)) / max(1, support.sum())
    hit, n_choice = choice_hits(pred)
    return {
        "f1_macro": float(np.mean(present)) if present else None,
        "f1_pondere": float(weighted),
        "exactitude": float((y == p).mean()) if len(y) else None,
        "kappa_quadratique": quadratic_kappa(cm),
        "erreur_niveau_moy": float(np.abs(y - p).mean()) if len(y) else None,
        "auc_couvert": roc_auc((y > 0).astype(int), [r["p_cov"] for r in pred]),
        "bon_choix_operateur": hit,
        "cellules_avec_choix": n_choice,
        **{f"f1_{LEVELS[c]}": f1[c] for c in range(K)},
        "_confusion": cm.tolist(),
    }


# ------------------------------------------------------------------ modèles
def class_weights(rows: list[dict]) -> dict[int, float]:
    counts = np.bincount([int(r["label"]) for r in rows], minlength=K)
    n = counts.sum()
    return {c: (float(n / (K * counts[c])) if counts[c] else 0.0) for c in range(K)}


def model_pipeline(name: str):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    va = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
    if name == "regression_logistique":
        return Pipeline(stages=[va, StandardScaler(inputCol="raw_features", outputCol="features",
                                                   withMean=True, withStd=True),
                                LogisticRegression(featuresCol="features", labelCol="label", weightCol="w",
                                                   family="multinomial", maxIter=200, regParam=0.01)])
    if name == "foret_aleatoire":
        return Pipeline(stages=[va, RandomForestClassifier(featuresCol="raw_features", labelCol="label",
                                                           weightCol="w", numTrees=150, maxDepth=8,
                                                           minInstancesPerNode=5, featureSubsetStrategy="sqrt",
                                                           seed=SEED)])
    raise ValueError(name)


ML_MODELS = ["regression_logistique", "foret_aleatoire"]
BASELINES = ["baseline_majorite", "baseline_paliers_distance"]


def to_df(spark: SparkSession, rows: list[dict], weights: dict[int, float]) -> DataFrame:
    cols = ["cell_id", "operator", "label"] + FEATURES
    data = [tuple([r["cell_id"], r["operator"], float(r["label"])] + [float(r[f]) for f in FEATURES])
            + (float(weights.get(int(r["label"]), 1.0)),) for r in rows]
    schema = ("cell_id string, operator string, label double, "
              + ", ".join(f"{f} double" for f in FEATURES) + ", w double")
    return spark.createDataFrame(data, schema)


def predict_ml(spark, name: str, train: list[dict], test: list[dict]) -> list[dict]:
    from pyspark.ml.functions import vector_to_array

    model = model_pipeline(name).fit(to_df(spark, train, class_weights(train)))
    out = (model.transform(to_df(spark, test, {}))
           .select("cell_id", "operator", "label", vector_to_array("probability").alias("p")).collect())
    return [as_pred(r["cell_id"], r["operator"], int(r["label"]), list(r["p"])) for r in out]


def as_pred(cell_id, operator, y, probs) -> dict:
    p = np.zeros(K)
    p[:min(K, len(probs))] = probs[:K]
    p = p / p.sum() if p.sum() > 0 else np.full(K, 1 / K)
    return {"cell_id": cell_id, "operator": operator, "y": int(y), "probs": p.tolist(),
            "pred": int(np.argmax(p)), "p_cov": float(1 - p[0]), "expected": float(np.dot(p, np.arange(K)))}


def predict_baseline(name: str, train: list[dict], test: list[dict]) -> list[dict]:
    """Distribution des classes de l'opérateur (majorité) ou de l'opérateur dans le décile de distance."""
    def dist(rs):
        c = np.bincount([int(r["label"]) for r in rs], minlength=K).astype(float)
        return c / c.sum() if c.sum() else np.full(K, 1 / K)

    out = []
    for op in OPERATORS:
        tr = [r for r in train if r["operator"] == op]
        te = [r for r in test if r["operator"] == op]
        if not te:
            continue
        overall = dist(tr)
        if name == "baseline_majorite":
            for r in te:
                out.append(as_pred(r["cell_id"], op, r["label"], overall.tolist()))
            continue
        edges = np.unique(np.quantile([r["d_op_km"] for r in tr], np.linspace(0, 1, 11))) if tr else np.array([0.0])
        bins = {}
        for r in tr:
            bins.setdefault(int(np.searchsorted(edges, r["d_op_km"], side="right")), []).append(r)
        table = {b: dist(rs) for b, rs in bins.items() if len(rs) >= 5}
        for r in te:
            b = int(np.searchsorted(edges, r["d_op_km"], side="right"))
            out.append(as_pred(r["cell_id"], op, r["label"], table.get(b, overall).tolist()))
    return out


def cross_validate(spark, rows: list[dict], scheme: str, models: list[str]) -> tuple[dict, dict]:
    """→ ({modèle: prédictions hors-pli}, {modèle: [métriques par pli]})."""
    key = f"fold_{scheme}"
    oof = {m: [] for m in models}
    per_fold = {m: [] for m in models}
    for k in range(N_FOLDS):
        train = [r for r in rows if r[key] != k]
        test = [r for r in rows if r[key] == k]
        if not test or not train:
            continue
        for m in models:
            pr = predict_baseline(m, train, test) if m in BASELINES else predict_ml(spark, m, train, test)
            oof[m] += pr
            ev = evaluate(pr)
            per_fold[m].append({"fold": k, **{x: ev[x] for x in ("f1_macro", "exactitude", "auc_couvert")}})
        log.info("    %s %s | %s", scheme, bar(k + 1, N_FOLDS, 10),
                 kv(pli=k + 1, test=len(test), entrainement=len(train)))
    return oof, per_fold


def importance(model, name: str) -> list[tuple[str, float]]:
    last = model.stages[-1]
    if name == "foret_aleatoire":
        vals = last.featureImportances.toArray()
    else:
        vals = np.abs(last.coefficientMatrix.toArray()).mean(axis=0)
        vals = vals / vals.sum() if vals.sum() else vals
    return sorted(zip(FEATURES, (float(v) for v in vals)), key=lambda t: -t[1])


# ------------------------------------------------------------------ « où marcher pour capter ? »
def walk_minutes(d_km, dz_m):
    """Temps de marche (règle randonnée : 4 km/h à plat + 300 m de dénivelé positif à l'heure)."""
    return 15.0 * np.asarray(d_km, dtype=float) + 0.2 * np.maximum(np.asarray(dz_m, dtype=float), 0.0)


def predict_matrix(spark, model, X: np.ndarray) -> np.ndarray:
    """Probabilités (n, K) du modèle MLlib pour une matrice de features (ordre conservé)."""
    from pyspark.ml.functions import vector_to_array

    df = spark.createDataFrame([(i, *map(float, x)) for i, x in enumerate(X)],
                               "i long, " + ", ".join(f"{f} double" for f in FEATURES))
    out = model.transform(df).select("i", vector_to_array("probability").alias("p")).collect()
    P = np.zeros((len(X), K))
    for r in out:
        p = np.asarray(r["p"][:K], dtype=float)
        P[r["i"], :p.size] = p
    return P


def fmt_km(d: float) -> str:
    return (f"{d:.1f}" if d < 10 else f"{d:.0f}").replace(".", ",")


def advice(op: str, here: float, p: float, d: float, az: float, dz: float, minutes: float) -> str:
    name = OP_NAMES[op]
    if d <= 0:
        return (f"Reste ici : {p:.0%} de chances de capter {name}" if p >= 0.2 else
                f"Aucun point à moins de {WALK_MAX_MIN:.0f} min n'améliore nettement la réception "
                f"(meilleure chance : {p:.0%} avec {name})").replace("%", " %")
    return (f"Marche {fmt_km(d)} km vers le {compass(az)} ({dz:+.0f} m, ~{minutes:.0f} min) : "
            f"{p:.0%} de chances de capter {name} (contre {here:.0%} ici)").replace("%", " %")


def walk_advice(spark, model, cells: list[dict], terrains: dict, ant: Antennas, medians: dict,
                batch_cells: int = 60) -> tuple[list[tuple], dict]:
    """Applique le modèle final aux points IGN à distance de marche de chaque cellule.
    → (lignes cellule x opérateur, {cell_id: meilleur conseil tous opérateurs})."""
    med = np.array([medians.get(f, 0.0) for f in FEATURES])
    todo = [c for c in cells if terrains.get(c["cell_id"]) is not None]
    per_op_rows, best_by_cell = [], {}
    for s in range(0, len(todo), batch_cells):
        blocks, metas = [], []
        for c in todo[s:s + batch_cells]:
            t = terrains[c["cell_id"]]
            wl, wo, wz, wd, wa = t.walk
            plat = np.append(c["lat"], wl)
            plon = np.append(c["lon"], wo)
            pz = np.append(t.z0, wz)
            dk = np.append(0.0, wd)
            az = np.append(0.0, wa)
            feats = point_features(plat, plon, pz, t, ant, c["lat"], c["lon"])
            for op in OPERATORS:
                X = np.stack([feats[op][f] for f in FEATURES], axis=1)
                X = np.where(np.isnan(X), med[None, :], X)
                blocks.append(X)
                metas.append((c, op, plat, plon, pz, dk, az))
        P = predict_matrix(spark, model, np.concatenate(blocks))
        k = 0
        for (c, op, plat, plon, pz, dk, az), X in zip(metas, blocks):
            p_cov = 1 - P[k:k + len(X), 0]
            k += len(X)
            dz = pz - pz[0]
            minutes = walk_minutes(dk, dz)
            score = np.where(minutes <= WALK_MAX_MIN, p_cov - WALK_PENALTY * minutes, -np.inf)
            j = int(np.argmax(score))
            if score[j] <= score[0]:
                j = 0                                   # rester sur place est au moins aussi bien
            rec = {"cell_id": c["cell_id"], "operator": op, "p_ici": float(p_cov[0]), "p_point": float(p_cov[j]),
                   "gain": float(p_cov[j] - p_cov[0]), "lat": float(plat[j]), "lon": float(plon[j]),
                   "z": float(pz[j]), "distance_km": float(dk[j]), "cap_deg": float(az[j]),
                   "direction": compass(az[j]) if j else "ici", "denivele_m": float(dz[j]),
                   "minutes": float(minutes[j]), "score": float(score[j]), "points": int(len(X))}
            rec["conseil"] = advice(op, rec["p_ici"], rec["p_point"], rec["distance_km"], rec["cap_deg"],
                                    rec["denivele_m"], rec["minutes"])
            per_op_rows.append(rec)
            cur = best_by_cell.get(c["cell_id"])
            if cur is None or rec["score"] > cur["score"]:
                best_by_cell[c["cell_id"]] = rec
        log.info("    marche %s | %s", bar(min(s + batch_cells, len(todo)), len(todo), 10),
                 kv(cellules=min(s + batch_cells, len(todo)), points=len(np.concatenate(blocks)) // len(OPERATORS)))
    return per_op_rows, best_by_cell


def neighbour_eval(rows: list[dict], oof: dict[str, list[dict]]) -> dict[str, dict]:
    """Évaluation HONNÊTE du conseil de déplacement avec les vraies données ARCEP :
    depuis chaque cellule, parmi les cellules voisines (<= NEIGHBOR_KM) et les 4 opérateurs, la méthode
    désigne UNE destination ; succès si l'ARCEP y déclare réellement la 4G pour cet opérateur.
    Les probabilités sont hors-pli (le département de la cellule voisine n'a pas servi à l'entraînement)."""
    feat = {(r["cell_id"], r["operator"]): r for r in rows}
    ids = sorted({r["cell_id"] for r in rows})
    lat = np.array([feat[(c, OPERATORS[0])]["lat"] for c in ids])
    lon = np.array([feat[(c, OPERATORS[0])]["lon"] for c in ids])
    y = {k: int(r["label"]) for k, r in feat.items()}
    D = haversine_km(lat[:, None], lon[:, None], lat, lon)
    np.fill_diagonal(D, np.inf)
    pc = {m: {(p["cell_id"], p["operator"]): p["p_cov"] for p in preds} for m, preds in oof.items()}
    methods = list(oof) + ["regle_voisin_le_plus_haut", "regle_antenne_la_plus_proche", "hasard"]
    hits = {m: {"all": [], "sans_reseau": []} for m in methods}
    ceiling = []
    for i, c in enumerate(ids):
        nb = [ids[j] for j in np.where(D[i] <= NEIGHBOR_KM)[0]]
        if not nb:
            continue
        pairs = [(n, op) for n in nb for op in OPERATORS]
        reach = [y[p] > 0 for p in pairs]
        ceiling.append(any(reach))
        if not any(reach):
            continue                                    # rien de couvert à portée : aucun conseil ne peut réussir
        here_dead = all(y[(c, op)] == 0 for op in OPERATORS)
        picks = {m: max(pairs, key=lambda p: pc[m].get(p, 0.0)) for m in oof}
        hi = max(nb, key=lambda n: feat[(n, OPERATORS[0])]["center_z"]
                 if feat[(n, OPERATORS[0])]["center_z"] is not None else -1e9)
        picks["regle_voisin_le_plus_haut"] = (hi, min(OPERATORS, key=lambda op: feat[(hi, op)]["d_op_km"]))
        picks["regle_antenne_la_plus_proche"] = min(pairs, key=lambda p: feat[p]["d_op_km"])
        for m, p in picks.items():
            hits[m]["all"].append(y[p] > 0)
            if here_dead:
                hits[m]["sans_reseau"].append(y[p] > 0)
        hits["hasard"]["all"].append(float(np.mean(reach)))
        if here_dead:
            hits["hasard"]["sans_reseau"].append(float(np.mean(reach)))
    out = {}
    for m, h in hits.items():
        out[m] = {"succes_deplacement": float(np.mean(h["all"])) if h["all"] else None,
                  "succes_deplacement_sans_reseau_ici": float(np.mean(h["sans_reseau"])) if h["sans_reseau"] else None,
                  "cellules_evaluees": float(len(h["all"])),
                  "cellules_evaluees_sans_reseau_ici": float(len(h["sans_reseau"]))}
    out["_plafond"] = {"part_cellules_avec_voisin_couvert": float(np.mean(ceiling)) if ceiling else None}
    return out


# ------------------------------------------------------------------ run
def run(ingest_ts: str, spark: SparkSession | None = None, datalake_uri: str | None = None) -> dict:
    t0 = time.time()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    out = f"{root}/{LAYER_USAGE}/{OUT}"
    own = spark is None
    spark = spark or build_spark(app_name="ml-arcep-operateurs")
    steps = 9

    def step(i, label, **f):
        log.info("[%d/%d] %s %s | %s", i, steps, bar(i - 1, steps, 10), label, kv(**f))

    try:
        cov = read_table(spark, f"{root}/{LAYER_USAGE}/arcep/cells_coverage", ingest_ts, "arcep_cells")
        cells = [r.asDict() for r in cov.select("cell_id", "lat", "lon", *[f"cov_{op}" for op in OPERATORS])
                 .dropDuplicates(["cell_id"]).collect()]
        anfr = read_table(spark, f"{root}/{LAYER_FMT}/anfr/antennes", ingest_ts, "anfr")
        ant, dep = anfr_tables(anfr)
        try:
            ign_df = read_table(spark, f"{root}/{LAYER_FMT}/ign/altimetrie", ingest_ts, "ign")
            ign = {r["cell_id"]: r.asDict(recursive=True) for r in
                   ign_df.select("cell_id", "center_z", "profiles", "azimuths_deg", "distances_km").collect()}
        except Exception as exc:                       # relief optionnel : features imputées
            log.warning("IGN indisponible (%s) : features relief imputées", exc)
            ign = {}
        terrains = {c["cell_id"]: Terrain.from_row(c, ign.get(c["cell_id"])) for c in cells}
        n_all = len(cells)
        if any(t is not None for t in terrains.values()):
            # Masque terre/mer (comme Beacon) : sans altitude IGN, la cellule est en mer. La garder avec un
            # relief imputé apprendrait au modèle « relief par défaut = mer = aucune couverture » (fuite).
            cells = [c for c in cells if terrains.get(c["cell_id"]) is not None]
        step(1, "lecture", cellules=len(cells), en_mer_exclues=n_all - len(cells),
             **{f"supports4g_{op}": ant.count[op] for op in OPERATORS})
        if len(cells) < 50:
            raise RuntimeError(f"ml : seulement {len(cells)} cellules ARCEP")

        rows = build_rows(cells, ant, dep, terrains)
        medians = impute(rows)
        assign_folds(rows)
        counts = np.bincount([int(r["label"]) for r in rows], minlength=K)
        step(2, "features", lignes=len(rows), features=len(FEATURES),
             departements=len({r["department"] for r in rows}),
             **{f"classe_{LEVELS[c]}": int(counts[c]) for c in range(K)})

        models = BASELINES + ML_MODELS
        oof_s, folds_s = cross_validate(spark, rows, "spatial", models)
        step(3, "validation spatiale", plis=N_FOLDS, modeles=len(models))
        oof_r, folds_r = cross_validate(spark, rows, "random", models)
        step(4, "validation aléatoire", plis=N_FOLDS)

        results = {("spatial", m): evaluate(oof_s[m]) for m in models}
        results.update({("random", m): evaluate(oof_r[m]) for m in models})
        best = max(ML_MODELS, key=lambda m: results[("spatial", m)]["f1_macro"] or 0)
        for m in models:
            ev = results[("spatial", m)]
            log.info("    %-26s spatial f1_macro=%.3f exactitude=%.3f kappa=%.3f auc_couvert=%s bon_choix=%s",
                     m, ev["f1_macro"] or 0, ev["exactitude"] or 0, ev["kappa_quadratique"] or 0,
                     f"{ev['auc_couvert']:.3f}" if ev["auc_couvert"] is not None else "-",
                     f"{ev['bon_choix_operateur']:.3f}" if ev["bon_choix_operateur"] is not None else "-")

        final = model_pipeline(best).fit(to_df(spark, rows, class_weights(rows)))
        model_path = f"{out}/model/{ingest_ts}"
        final.write().overwrite().save(model_path)
        imp = importance(final, best)
        step(5, "modèle final", meilleur=best, chemin=model_path)

        nev = neighbour_eval(rows, oof_s)
        for m, ev in nev.items():
            if not m.startswith("_"):
                log.info("    voisins %-28s succes=%s sans_reseau_ici=%s (n=%d)", m,
                         f"{ev['succes_deplacement']:.3f}" if ev["succes_deplacement"] is not None else "-",
                         f"{ev['succes_deplacement_sans_reseau_ici']:.3f}"
                         if ev["succes_deplacement_sans_reseau_ici"] is not None else "-",
                         ev["cellules_evaluees"])
        step(6, "évaluation déplacement", voisins_km=NEIGHBOR_KM,
             plafond=f"{nev['_plafond']['part_cellules_avec_voisin_couvert'] or 0:.3f}")
        walk_rows, walk_best = walk_advice(spark, final, cells, terrains, ant, medians)
        step(7, "où marcher", cellules=len(walk_best), lignes=len(walk_rows))

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        feat = {(r["cell_id"], r["operator"]): r for r in rows}
        pred_rows = []
        for p in oof_s[best]:
            r = feat[(p["cell_id"], p["operator"])]
            pred_rows.append((
                p["cell_id"], r["lat"], r["lon"], r["department"], p["operator"], OP_NAMES[p["operator"]],
                r["niveau_arcep"], p["y"], p["pred"], LEVELS[p["pred"]], *[float(x) for x in p["probs"]],
                p["p_cov"], p["expected"], p["pred"] == p["y"], r["d_op_km"], r["horizon_to_op_deg"],
                float(r["op_rank"]), best, ingest_ts, now,
            ))
        pred_df = spark.createDataFrame(pred_rows, (
            "cell_id string, lat double, lon double, department string, operator string, operator_name string, "
            "niveau_arcep string, y_true int, y_pred int, niveau_predit string, "
            + ", ".join(f"proba_{lv} double" for lv in LEVELS)
            + ", p_couvert double, niveau_attendu double, correct boolean, d_op_km double, "
              "horizon_to_op_deg double, op_rank double, model string, ingest_ts string, trained_at string"))

        by_cell: dict[str, list[dict]] = {}
        for p in oof_s[best]:
            by_cell.setdefault(p["cell_id"], []).append(p)
        cell_rows = []
        for cid, ps in by_cell.items():
            pick = max(ps, key=lambda p: (p["expected"], -OPERATORS.index(p["operator"])))
            best_true = max(p["y"] for p in ps)
            r = feat[(cid, pick["operator"])]
            w = walk_best.get(cid) or {}
            cell_rows.append((
                cid, r["lat"], r["lon"], r["department"], pick["operator"], OP_NAMES[pick["operator"]],
                LEVELS[pick["pred"]], pick["expected"], pick["p_cov"], LEVELS[pick["y"]], LEVELS[best_true],
                (pick["y"] == best_true) if best_true > 0 else None,
                sum(1 for p in ps if p["pred"] > 0), sum(1 for p in ps if p["y"] > 0),
                w.get("operator"), OP_NAMES.get(w.get("operator")), w.get("lat"), w.get("lon"), w.get("z"),
                w.get("distance_km"), w.get("direction"), w.get("cap_deg"), w.get("denivele_m"),
                w.get("minutes"), w.get("p_ici"), w.get("p_point"), w.get("gain"), w.get("conseil"),
                best, ingest_ts, now,
            ))
        cell_df = spark.createDataFrame(cell_rows, (
            "cell_id string, lat double, lon double, department string, operateur_recommande string, "
            "operateur_recommande_nom string, niveau_predit string, niveau_attendu double, p_couvert double, "
            "niveau_reel_choix string, meilleur_niveau_reel string, bon_choix boolean, "
            "n_operateurs_couverts_predits int, n_operateurs_couverts_reels int, "
            "marche_operateur string, marche_operateur_nom string, marche_lat double, marche_lon double, "
            "marche_altitude_m double, marche_distance_km double, marche_direction string, marche_cap_deg double, "
            "marche_denivele_m double, marche_minutes double, p_couvert_ici double, p_couvert_point double, "
            "gain_marche double, conseil string, model string, ingest_ts string, trained_at string"))

        walk_df = spark.createDataFrame(
            [(w["cell_id"], w["operator"], OP_NAMES[w["operator"]], w["p_ici"], w["p_point"], w["gain"], w["lat"],
              w["lon"], w["z"], w["distance_km"], w["direction"], w["cap_deg"], w["denivele_m"], w["minutes"],
              w["points"], w["conseil"], best, ingest_ts, now) for w in walk_rows],
            "cell_id string, operator string, operator_name string, p_couvert_ici double, p_couvert_point double, "
            "gain double, lat double, lon double, altitude_m double, distance_km double, direction string, "
            "cap_deg double, denivele_m double, minutes double, points_testes int, conseil string, model string, "
            "ingest_ts string, trained_at string")

        metric_rows = []
        for (scheme, m), ev in results.items():
            for name, val in ev.items():
                if name.startswith("_") or val is None:
                    continue
                metric_rows.append((scheme, m, m in BASELINES, m == best, "all", name, float(val),
                                    ingest_ts, now))
            for c_true in range(K):
                for c_pred in range(K):
                    metric_rows.append((scheme, m, m in BASELINES, m == best, "all",
                                        f"confusion_{LEVELS[c_true]}__{LEVELS[c_pred]}",
                                        float(ev["_confusion"][c_true][c_pred]), ingest_ts, now))
        for scheme, folds in (("spatial", folds_s), ("random", folds_r)):
            for m, fs in folds.items():
                for f in fs:
                    for name in ("f1_macro", "exactitude", "auc_couvert"):
                        if f[name] is not None:
                            metric_rows.append((scheme, m, m in BASELINES, m == best, str(f["fold"]), name,
                                                float(f[name]), ingest_ts, now))
        for m, ev in nev.items():
            for name, val in ev.items():
                if val is not None:
                    metric_rows.append(("voisins", m if not m.startswith("_") else "plafond",
                                        m in BASELINES or m.startswith(("regle_", "hasard")), m == best, "all",
                                        name, float(val), ingest_ts, now))
        for op in OPERATORS:
            ev = evaluate([p for p in oof_s[best] if p["operator"] == op])
            for name in ("f1_macro", "exactitude", "auc_couvert"):
                if ev[name] is not None:
                    metric_rows.append(("spatial", best, False, True, f"op_{op}", name, float(ev[name]),
                                        ingest_ts, now))
        metric_df = spark.createDataFrame(metric_rows, (
            "scheme string, model string, is_baseline boolean, is_best boolean, fold string, metric string, "
            "value double, ingest_ts string, trained_at string"))

        imp_df = spark.createDataFrame(
            [(best, f, float(v), i + 1, float(medians.get(f, 0.0)), ingest_ts, now) for i, (f, v) in enumerate(imp)],
            "model string, feature string, importance double, rank int, median double, ingest_ts string, "
            "trained_at string")
        step(8, "tables", predictions=len(pred_rows), cellules=len(cell_rows), metriques=len(metric_rows))

        for name, df in (("predictions", pred_df), ("cells", cell_df), ("walk", walk_df), ("metrics", metric_df),
                         ("importance", imp_df)):
            w = df.write.format(FMT).mode("overwrite")
            if FMT == "delta":
                w = w.option("replaceWhere", f"ingest_ts = '{ingest_ts}'")
            w.partitionBy("ingest_ts").save(f"{out}/{name}")

        s, rnd = results[("spatial", best)], results[("random", best)]
        base = results[("spatial", "baseline_paliers_distance")]
        summary = {
            "destination": out, "model_path": model_path, "best_model": best, "rows": len(rows),
            "cells": len(cell_rows), "f1_macro_spatial": s["f1_macro"], "f1_macro_random": rnd["f1_macro"],
            "f1_macro_baseline_distance": base["f1_macro"], "auc_couvert_spatial": s["auc_couvert"],
            "bon_choix_operateur": s["bon_choix_operateur"],
            "bon_choix_baseline_distance": base["bon_choix_operateur"],
            "top_features": [f for f, _ in imp[:5]],
            "succes_deplacement": nev[best]["succes_deplacement"],
            "succes_deplacement_baseline_antenne": nev["regle_antenne_la_plus_proche"]["succes_deplacement"],
            "succes_deplacement_hasard": nev["hasard"]["succes_deplacement"],
            "cellules_avec_conseil_marche": len(walk_best),
        }
        step(9, "écriture", destination=out)
        log.info("bilan %s | %s", bar(1, 1), kv(
            source="ml_arcep_operateurs", statut="ok", run=ingest_ts, modele=best,
            f1_macro_spatial=f"{s['f1_macro']:.3f}", f1_macro_aleatoire=f"{rnd['f1_macro']:.3f}",
            f1_macro_baseline=f"{base['f1_macro']:.3f}",
            bon_choix=f"{s['bon_choix_operateur']:.3f}" if s["bon_choix_operateur"] is not None else "-",
            duree=f"{time.time() - t0:.0f}s"))
        return summary
    finally:
        if own:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="ML : niveau de couverture ARCEP par opérateur")
    ap.add_argument("ingest_ts")
    log.info("terminé : %s", run(ap.parse_args().ingest_ts))


if __name__ == "__main__":
    main()
