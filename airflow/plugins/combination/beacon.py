"""
Combination Beacon — « puis-je sortir et appeler les secours d'ici ? »

Lecture (formatted, Delta HDFS, dernière partition <= run) :
    openmeteo  cellules en zone blanche + prévisions horaires
    anfr       supports → département de chaque cellule (support le plus proche)
    vigilance  couleur Météo-France par département (J / J1)
    celestrak  orbites Globalstar / Iridium (LEO) + Inmarsat / Alphasat (GEO)
    vizier     étoiles repères de navigation
    jpl        couverture DE421 (contrôle) ; le .bsp raw sert au calcul Soleil / Lune

Écriture : hdfs://…/datalake/usage/beacon/cells_hourly
           1 ligne / cellule / heure, partition ingest_ts (overwrite idempotent)

Calculs astronomiques (driver, Skyfield + DE421 + SGP4) :
    pour chaque heure, position ITRS (km) du Soleil, de la Lune, de chaque satellite
    et direction de chaque étoile → petite table « bodies » (~ H x 170 lignes).
Géométrie (Spark) :
    cellule x heure x corps → élévation / azimut topocentriques (WGS84),
    puis agrégation : satellites visibles, nuit, étoiles utilisables.
Décision :
    status = GO / PRUDENCE / NO_GO + liste des raisons.

Dépendance : skyfield (apporte sgp4 et jplephem) — ajoutée à requirements.txt.
"""
from __future__ import annotations

import logging
import math
import os
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from ingestion.vizier_hipparcos import NAV_STARS
from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("combine_beacon")

LAYER_FMT = "formatted"
LAYER_RAW = "raw"
LAYER_USAGE = "usage"
API = "beacon"
ENTITY = "cells_hourly"

# ------------------------------------------------------------------ paramètres
HORIZON_H = int(os.getenv("BEACON_HORIZON_H", "24"))   # heures à partir de l'heure du run
MASK_LEO_DEG = 10.0     # élévation mini Globalstar / Iridium (liaison fiable)
MASK_GEO_DEG = 5.0      # élévation mini Inmarsat / Alphasat
STAR_MIN_EL = 10.0      # étoile exploitable au-dessus de 10°
STAR_MAX_EL = 80.0      # trop haute = azimut peu lisible
CIVIL_NIGHT = -6.0      # Soleil sous -6° : nuit civile
DARK_SKY = -12.0        # Soleil sous -12° : étoiles repères bien visibles
POLARIS_HIP = 11767

# Seuils météo (rafales km/h, pluie mm/h, visibilité m, température °C)
GUST_NOGO, GUST_WARN = 70.0, 50.0
RAIN_NOGO, RAIN_WARN = 4.0, 1.0
VIS_NOGO, VIS_WARN = 1000.0, 5000.0
TEMP_WARN = -10.0
WMO_NOGO = [65, 67, 75, 82, 86, 95, 96, 99]   # pluie/neige forte, averses violentes, orages

WGS84_A = 6378.137
WGS84_E2 = 6.69437999014e-3


# ------------------------------------------------------------------ logs (barre + clé=valeur)
def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    out = []
    for k, v in fields.items():
        s = str(v)
        out.append(f'{k}="{s}"' if " " in s else f"{k}={s}")
    return " ".join(out)


STEPS = 7


def step(i: int, label: str, **fields) -> None:
    log.info("[%d/%d] %s %s | %s", i, STEPS, bar(i - 1, STEPS, 10), label, kv(**fields))


# ------------------------------------------------------------------ lecture formatted
def latest(df: DataFrame, run_ts: str, name: str) -> DataFrame:
    """Dernière partition ingest_ts <= run (les données de référence ne sont pas réingérées)."""
    parts = [r[0] for r in df.select("ingest_ts").distinct().collect() if r[0]]
    ok = sorted(p for p in parts if p <= run_ts) or sorted(parts)
    if not ok:
        raise RuntimeError(f"beacon : formatted/{name} vide")
    chosen = ok[-1]
    if chosen != run_ts:
        log.info("%s : partition %s (run %s)", name, chosen, run_ts)
    return df.where(F.col("ingest_ts") == chosen)


def read_formatted(spark: SparkSession, root: str, api: str, run_ts: str) -> DataFrame:
    return latest(spark.read.format("delta").load(f"{root}/{LAYER_FMT}/{table(api)}"), run_ts, api)


# ------------------------------------------------------------------ cellules x heures (Open-Meteo)
def cell_hours(meteo: DataFrame, start: datetime, horizon_h: int) -> DataFrame:
    """Tableaux horaires → 1 ligne / cellule / heure, fenêtre [start, start + horizon)."""
    arrays = [
        ("temperature_2m", "temperature_c"),
        ("precipitation", "precip_mm"),
        ("precipitation_probability", "precip_prob_pct"),
        ("wind_speed_10m", "wind_kmh"),
        ("wind_gusts_10m", "gusts_kmh"),
        ("cloud_cover", "cloud_pct"),
        ("visibility", "visibility_m"),
        ("weather_code", "weather_code"),
    ]
    t0 = int(start.timestamp())
    t1 = t0 + horizon_h * 3600
    exploded = meteo.select(
        "cell_id", "lat", "lon", "elevation", "hourly_time", *[a for a, _ in arrays],
        F.posexplode("hourly_time").alias("i", "t"),
    )
    ts = F.to_timestamp("t", "yyyy-MM-dd'T'HH:mm")
    cols = [
        F.col("cell_id"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
        F.coalesce(F.col("elevation"), F.lit(0.0)).cast("double").alias("elevation_m"),
        ts.alias("ts_utc"),
        ts.cast("long").alias("ts_epoch"),
    ]
    for src, dst in arrays:
        cast = "long" if dst in ("precip_prob_pct", "cloud_pct", "weather_code") else "double"
        cols.append(F.element_at(F.col(src), F.col("i") + 1).cast(cast).alias(dst))
    return exploded.select(*cols).where(
        (F.col("ts_epoch") >= t0) & (F.col("ts_epoch") < t1)
    )


# ------------------------------------------------------------------ département (ANFR)
def _haversine_km(lat1, lon1, lat2, lon2):
    r = F.lit(6371.0)
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * r * F.asin(F.sqrt(a))


def _nearest(cells: DataFrame, supports: DataFrame, step_deg: float, radius: int) -> DataFrame:
    rng = F.array([F.lit(i) for i in range(-radius, radius + 1)])
    c = (
        cells.withColumn("dx", F.explode(rng))
        .withColumn("dy", F.explode(rng))
        .withColumn("bx", F.floor(F.col("lat") / step_deg).cast("long") + F.col("dx"))
        .withColumn("by", F.floor(F.col("lon") / step_deg).cast("long") + F.col("dy"))
    )
    s = supports.select(
        F.floor(F.col("s_lat") / step_deg).cast("long").alias("bx"),
        F.floor(F.col("s_lon") / step_deg).cast("long").alias("by"),
        "s_lat", "s_lon", "department",
    )
    j = c.join(s, ["bx", "by"]).withColumn(
        "dist", _haversine_km(F.col("lat"), F.col("lon"), F.col("s_lat"), F.col("s_lon"))
    )
    return j.groupBy("cell_id").agg(
        F.min_by("department", "dist").alias("department"),
        F.min("dist").alias("dist_support_km"),
    )


def norm_department(col):
    """ANFR '003' / '02A' / '075' → code vigilance '03' / '2A' / '75'."""
    d = F.trim(col.cast("string"))
    return F.when((F.length(d) == 3) & d.startswith("0"), F.substring(d, 2, 2)).otherwise(d)


def cell_departments(cells: DataFrame, anfr: DataFrame) -> DataFrame:
    supports = (
        anfr.where(F.col("lat").isNotNull() & F.col("lon").isNotNull() & F.col("department").isNotNull())
        .select(
            F.round("lat", 4).alias("s_lat"),
            F.round("lon", 4).alias("s_lon"),
            norm_department(F.col("department")).alias("department"),
        )
        .distinct()
        .cache()
    )
    first = _nearest(cells, supports, 0.1, 3)                      # ~ ±30 km
    missing = cells.join(first, "cell_id", "left_anti")
    second = _nearest(missing, supports, 0.5, 2)                   # ~ ±100 km
    return first.unionByName(second)


# ------------------------------------------------------------------ vigilance
def vigilance_by_hour(ch: DataFrame, vig: DataFrame, slots: DataFrame | None = None) -> DataFrame:
    """Couleur du département à cette heure-là (créneaux du bulletin, phénomène le plus grave).

    Repli si l'heure n'a pas de créneau : couleur max de la journée (J ou J1, heure de Paris).
    """
    v = vig.select(
        F.col("domain_id").cast("string").alias("domain_id"),
        F.col("echeance"),
        F.col("max_color_id").cast("int").alias("color_id"),
        F.to_date(F.substring("product_datetime", 1, 10)).alias("product_date"),
    )
    # domaines XX10 = bande littorale (vagues-submersion) : hors sujet pour une cellule à l'intérieur
    v = v.where(F.length("domain_id") <= 2).withColumnRenamed("domain_id", "dept")
    v = (
        v.withColumn(
            "v_date",
            F.when(F.col("echeance") == "J1", F.date_add("product_date", 1)).otherwise(F.col("product_date")),
        )
        .groupBy(F.col("dept").alias("v_dept"), "v_date")
        .agg(F.max("color_id").alias("vig_color_id"))
    )
    # J1 absent → on reprend la dernière carte connue du département
    fallback = v.groupBy(F.col("v_dept").alias("f_dept")).agg(
        F.max_by("vig_color_id", "v_date").alias("vig_last")
    )

    if slots is None:
        hourly = ch.select("department", "ts_epoch").distinct().withColumn("vig_hour", F.lit(None).cast("int"))
    else:
        s = slots.where(F.length("domain_id") <= 2).select("domain_id", "begin_epoch", "end_epoch", "color_id")
        hours = ch.select("department", "ts_epoch").distinct()
        hourly = (
            hours.join(F.broadcast(s), (F.col("department") == F.col("domain_id"))
                       & (F.col("ts_epoch") >= F.col("begin_epoch")) & (F.col("ts_epoch") < F.col("end_epoch")))
            .groupBy("department", "ts_epoch")
            .agg(F.max("color_id").alias("vig_hour"))
        )

    out = (
        ch.join(hourly, ["department", "ts_epoch"], "left")
        .withColumn("_d", F.to_date(F.from_utc_timestamp("ts_utc", "Europe/Paris")))
        .join(v, (F.col("department") == F.col("v_dept")) & (F.col("_d") == F.col("v_date")), "left")
        .join(fallback, F.col("department") == F.col("f_dept"), "left")
        .withColumn("vigilance_level", F.coalesce("vig_hour", "vig_color_id", "vig_last"))
        .drop("vig_hour", "v_dept", "v_date", "f_dept", "vig_color_id", "vig_last", "_d")
    )
    color = (
        F.when(F.col("vigilance_level") == 1, "vert")
        .when(F.col("vigilance_level") == 2, "jaune")
        .when(F.col("vigilance_level") == 3, "orange")
        .when(F.col("vigilance_level") == 4, "rouge")
        .otherwise("inconnue")
    )
    return out.withColumn("vigilance_color", color)


# ------------------------------------------------------------------ astronomie (driver)
BODY_SCHEMA = StructType(
    [
        StructField("ts_epoch", LongType()),
        StructField("kind", StringType()),       # sun | moon | sat | star
        StructField("body_id", StringType()),
        StructField("name", StringType()),
        StructField("grp", StringType()),        # groupe satellite
        StructField("orbit", StringType()),      # LEO | GEO
        StructField("vmag", DoubleType()),
        StructField("x", DoubleType()),
        StructField("y", DoubleType()),
        StructField("z", DoubleType()),
    ]
)


def find_ephemeris(run_ts: str) -> str:
    """de421.bsp : datalake local du conteneur, sinon téléchargé depuis HDFS raw/jpl/ephemerides/<ts>/."""
    local = Path(os.getenv("LOCAL_DATALAKE", "datalake")) / LAYER_RAW / "jpl" / "ephemerides"
    cands = sorted(local.glob("*/de421.bsp")) if local.is_dir() else []
    if cands:
        return str(cands[-1])

    from formatting.common import TS_RE
    from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client

    base = os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE).rstrip("/")
    client = hdfs_client()
    parent = f"{base}/{LAYER_RAW}/jpl/ephemerides"
    dirs = sorted(d for d in client.list(parent) if TS_RE.match(d))
    dirs = [d for d in dirs if d <= run_ts] or dirs
    if not dirs:
        raise RuntimeError(f"beacon : aucun de421.bsp sous {parent}")
    dst = Path(tempfile.gettempdir()) / "beacon_de421.bsp"
    client.download(f"{parent}/{dirs[-1]}/de421.bsp", str(dst), overwrite=True)
    return str(dst)


def sun_moon_itrs(eph, t):
    """Positions géocentriques apparentes ITRS (km) Soleil / Lune + fraction éclairée de la Lune."""
    from skyfield import almanac
    from skyfield.framelib import itrs

    earth = eph["earth"]
    sun = earth.at(t).observe(eph["sun"]).apparent().frame_xyz(itrs).km
    moon = earth.at(t).observe(eph["moon"]).apparent().frame_xyz(itrs).km
    illum = almanac.fraction_illuminated(eph, "moon", t)
    return sun, moon, illum


MEAN_MOTION_OK = {"LEO": (11.0, 16.5), "GEO": (0.9, 1.1)}   # révolutions / jour


# Orbite de service (révolutions / jour). Les satellites en montée d'orbite, en réserve ou retirés volent
# à une autre altitude : ils ne sont pas comptés comme joignables.
SERVICE_MM = {"GLOBALSTAR": 12.6227, "IRIDIUM": 14.3422}
SERVICE_TOL = 0.01


def in_service_orbit(name: str, mean_motion) -> bool:
    for prefix, nominal in SERVICE_MM.items():
        if name.upper().startswith(prefix):
            return abs(float(mean_motion) - nominal) < SERVICE_TOL
    return True                      # Inmarsat, Alphasat : règle GEO inchangée


def usable_satellite(row: dict) -> bool:
    """Vrai satellite de communication : ni corps de fusée (R/B) ni débris (DEB), orbite cohérente.

    La requête CelesTrak NAME=INMARSAT ramène aussi « INMARSAT 2-F2 R/B(PAM-D) » (étage de fusée,
    7,7 rév/j) : sans ce filtre il serait compté comme satellite GEO joignable.
    """
    name = str(row.get("object_name") or "").upper()
    # Inmarsat 5 / GX (bande Ka) : internet à haut débit, pas de messagerie d'urgence
    if name.startswith(("INMARSAT 5-", "INMARSAT GX")):
        return False
    if " R/B" in name or " DEB" in name or "(DEB" in name:
        return False
    lo, hi = MEAN_MOTION_OK.get(row.get("orbit"), (0.0, 99.0))
    mm = row.get("mean_motion")
    return mm is not None and lo <= float(mm) <= hi and in_service_orbit(name, mm)


def _satrec(row: dict):
    from sgp4.api import WGS72, Satrec

    epoch = datetime.fromisoformat(str(row["epoch"]).replace("Z", "")).replace(tzinfo=timezone.utc)
    jd = epoch.timestamp() / 86400.0 + 2440587.5
    s = Satrec()
    s.sgp4init(
        WGS72, "i", int(row["norad_cat_id"]) % 100000, jd - 2433281.5,
        float(row["bstar"] or 0.0), 0.0, 0.0,
        float(row["eccentricity"]),
        math.radians(float(row["arg_of_pericenter"])),
        math.radians(float(row["inclination"])),
        math.radians(float(row["mean_anomaly"])),
        float(row["mean_motion"]) * 2 * math.pi / 1440.0,
        math.radians(float(row["ra_of_asc_node"])),
    )
    return s


def compute_bodies(hours: list[datetime], sats: list[dict], stars: list[dict], eph, sun_moon=sun_moon_itrs):
    """→ (lignes BODY_SCHEMA, {ts_epoch: illumination Lune}, nb satellites rejetés)."""
    import numpy as np
    from skyfield.api import EarthSatellite, load
    from skyfield.framelib import itrs

    ts = load.timescale(builtin=True)
    t = ts.from_datetimes(hours)
    epochs = [int(h.timestamp()) for h in hours]
    rows: list[tuple] = []

    sun, moon, illum = sun_moon(eph, t)
    for k, e in enumerate(epochs):
        rows.append((e, "sun", "sun", "Soleil", None, None, None, *map(float, sun[:, k])))
        rows.append((e, "moon", "moon", "Lune", None, None, None, *map(float, moon[:, k])))
    moon_illum = {e: float(illum[k]) for k, e in enumerate(epochs)}

    bad = 0
    for r in sats:
        try:
            sat = EarthSatellite.from_satrec(_satrec(r), ts)
            xyz = sat.at(t).frame_xyz(itrs).km
            if not np.all(np.isfinite(xyz)):
                raise ValueError("propagation non finie")
        except Exception as exc:  # orbite corrompue / décroissance : on ignore ce satellite
            bad += 1
            log.warning("satellite ignoré %s : %s", r.get("object_name"), exc)
            continue
        for k, e in enumerate(epochs):
            rows.append(
                (e, "sat", str(r["norad_cat_id"]), r["object_name"], r["group"], r["orbit"], None,
                 *map(float, xyz[:, k]))
            )

    # Étoiles : direction ICRS → ITRS (précession, nutation, rotation terrestre), à « l'infini »
    rot = itrs.rotation_at(t)            # (3, 3, N)
    far = 1.0e9                          # km : parallaxe topocentrique nulle
    for s in stars:
        ra, dec = math.radians(float(s["ra_deg"])), math.radians(float(s["dec_deg"]))
        v = np.array([math.cos(dec) * math.cos(ra), math.cos(dec) * math.sin(ra), math.sin(dec)])
        u = np.einsum("ijn,j->in", rot, v) * far
        for k, e in enumerate(epochs):
            rows.append(
                (e, "star", str(s["hip"]), s["name"], None, None, float(s["vmag"]), *map(float, u[:, k]))
            )
    return rows, moon_illum, bad


# ------------------------------------------------------------------ géométrie (Spark)
def add_observer(df: DataFrame) -> DataFrame:
    lat, lon = F.radians("lat"), F.radians("lon")
    h = F.col("elevation_m") / 1000.0
    n = F.lit(WGS84_A) / F.sqrt(1 - WGS84_E2 * F.sin(lat) ** 2)
    return (
        df.withColumn("ox", (n + h) * F.cos(lat) * F.cos(lon))
        .withColumn("oy", (n + h) * F.cos(lat) * F.sin(lon))
        .withColumn("oz", (n * (1 - WGS84_E2) + h) * F.sin(lat))
    )


def look_angles(ch: DataFrame, bodies: DataFrame) -> DataFrame:
    """cellule-heure x corps → elev_deg / az_deg (repère local Est-Nord-Haut)."""
    j = add_observer(ch.select("cell_id", "lat", "lon", "elevation_m", "ts_epoch")).join(
        F.broadcast(bodies), "ts_epoch"
    )
    lat, lon = F.radians("lat"), F.radians("lon")
    dx, dy, dz = F.col("x") - F.col("ox"), F.col("y") - F.col("oy"), F.col("z") - F.col("oz")
    rng = F.sqrt(dx * dx + dy * dy + dz * dz)
    up = F.cos(lat) * F.cos(lon) * dx + F.cos(lat) * F.sin(lon) * dy + F.sin(lat) * dz
    east = -F.sin(lon) * dx + F.cos(lon) * dy
    north = -F.sin(lat) * F.cos(lon) * dx - F.sin(lat) * F.sin(lon) * dy + F.cos(lat) * dz
    return j.select(
        "cell_id", "ts_epoch", "kind", "body_id", "name", "grp", "orbit", "vmag",
        F.degrees(F.asin(up / rng)).alias("el"),
        F.pmod(F.degrees(F.atan2(east, north)), F.lit(360.0)).alias("az"),
    )


def sky_summary(angles: DataFrame) -> DataFrame:
    kind, el = F.col("kind"), F.col("el")
    is_leo = (kind == "sat") & (F.col("orbit") == "LEO") & (el >= MASK_LEO_DEG)
    is_geo = (kind == "sat") & (F.col("orbit") == "GEO") & (el >= MASK_GEO_DEG)
    star_ok = (kind == "star") & (el >= STAR_MIN_EL) & (el <= STAR_MAX_EL)
    polaris = (kind == "star") & (F.col("body_id") == str(POLARIS_HIP))

    agg = angles.groupBy("cell_id", "ts_epoch").agg(
        F.max(F.when(kind == "sun", el)).alias("sun_elev_deg"),
        F.max(F.when(kind == "moon", el)).alias("moon_elev_deg"),
        F.count(F.when(is_leo, 1)).alias("sat_leo_visible"),
        F.count(F.when(is_leo & (F.col("grp") == "globalstar"), 1)).alias("sat_globalstar_visible"),
        F.count(F.when(is_leo & F.col("grp").startswith("iridium"), 1)).alias("sat_iridium_visible"),
        F.count(F.when(is_geo, 1)).alias("sat_geo_visible"),
        F.max(F.when(is_leo, el)).alias("leo_best_elev_deg"),
        F.max(F.when(is_geo, el)).alias("geo_best_elev_deg"),
        F.max_by(F.when(is_geo, F.col("name")), F.when(is_geo, el)).alias("geo_best_name"),
        F.max(F.when(polaris, el)).alias("polaris_elev_deg"),
        F.max(F.when(polaris, F.col("az"))).alias("polaris_az_deg"),
        F.count(F.when(star_ok, 1)).alias("stars_visible_n"),
        F.collect_list(
            F.when(star_ok, F.struct("vmag", "name", F.round("az").cast("int").alias("az")))
        ).alias("_stars"),
    )
    top = F.slice(F.array_sort("_stars"), 1, 5)
    return agg.withColumn(
        "stars_reperes",
        F.concat_ws(" · ", F.transform(top, lambda s: F.concat(s["name"], F.lit(" "), s["az"].cast("string"), F.lit("°")))),
    ).drop("_stars")


# ------------------------------------------------------------------ décision
def decide(df: DataFrame) -> DataFrame:
    g, p, v, t = F.col("gusts_kmh"), F.col("precip_mm"), F.col("visibility_m"), F.col("temperature_c")
    wc, vig = F.col("weather_code"), F.col("vigilance_level")

    nogo = [
        (g >= GUST_NOGO, f"rafales >= {GUST_NOGO:.0f} km/h"),
        (p >= RAIN_NOGO, f"pluie >= {RAIN_NOGO:.0f} mm/h"),
        (v < VIS_NOGO, "visibilité < 1 km"),
        (wc.isin(WMO_NOGO), "orage ou précipitations fortes"),
        (vig == 4, "vigilance rouge"),
    ]
    warn = [
        ((g >= GUST_WARN) & (g < GUST_NOGO), f"rafales >= {GUST_WARN:.0f} km/h"),
        ((p >= RAIN_WARN) & (p < RAIN_NOGO), "pluie modérée"),
        ((v >= VIS_NOGO) & (v < VIS_WARN), "visibilité < 5 km"),
        (t <= TEMP_WARN, f"froid <= {TEMP_WARN:.0f} °C"),
        (vig == 3, "vigilance orange"),
        (~F.col("sat_link"), "aucun satellite d'urgence visible"),
        (F.col("is_night") & ~F.col("sky_navigation_ok"), "nuit sans repère céleste"),
    ]

    def reasons(rules):
        return F.filter(F.array(*[F.when(c, F.lit(msg)) for c, msg in rules]), lambda x: x.isNotNull())

    out = (
        df.withColumn("sat_link", (F.col("sat_leo_visible") + F.col("sat_geo_visible")) > 0)
        .withColumn("is_night", F.col("sun_elev_deg") < CIVIL_NIGHT)
        .withColumn("is_dark", F.col("sun_elev_deg") < DARK_SKY)
        .withColumn(
            "sky_navigation_ok",
            F.col("is_dark")
            & (F.col("cloud_pct") < 50)
            & ((F.col("polaris_elev_deg") > 0) | (F.col("stars_visible_n") >= 3)),
        )
        .withColumn("_nogo", reasons(nogo))
        .withColumn("_warn", reasons(warn))
    )
    status = (
        F.when(F.size("_nogo") > 0, "NO_GO").when(F.size("_warn") > 0, "PRUDENCE").otherwise("GO")
    )
    meteo = (
        F.when(F.exists("_nogo", lambda r: ~r.startswith("vigilance")), "NO_GO")
        .when(F.exists("_warn", lambda r: r.startswith("rafales") | r.startswith("pluie")
                       | r.startswith("visibilité") | r.startswith("froid")), "PRUDENCE")
        .otherwise("GO")
    )
    return (
        out.withColumn("status", status)
        .withColumn("meteo_status", meteo)
        .withColumn("reasons", F.concat("_nogo", "_warn"))
        .drop("_nogo", "_warn")
    )


# ------------------------------------------------------------------ pipeline
def combine(
    spark: SparkSession,
    meteo: DataFrame,
    anfr: DataFrame,
    vig: DataFrame,
    sats: list[dict],
    stars: list[dict],
    eph,
    run_ts: str,
    horizon_h: int = HORIZON_H,
    sun_moon=sun_moon_itrs,
    ign: DataFrame | None = None,
    arcep: DataFrame | None = None,
    vig_slots: DataFrame | None = None,
) -> tuple[DataFrame, dict]:
    start = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ").replace(
        minute=0, second=0, tzinfo=timezone.utc
    )
    sea = 0
    if ign is not None and ign.limit(1).count() > 0:
        # Masque terre/mer : le contour France de la grille est grossier, ~25 % des cellules
        # « zone blanche » côtières sont EN MER (altitude Open-Meteo 0 m). L'IGN (RGE ALTI) n'a
        # pas de donnée en mer → on ne garde que les cellules avec une altitude IGN, et on
        # utilise cette altitude (précision métrique) plutôt que celle d'Open-Meteo (~90 m).
        n_all = meteo.select("cell_id").distinct().count()
        land = ign.where(F.col("center_z").isNotNull()).select("cell_id", F.col("center_z").alias("_z_ign"))
        meteo = (meteo.join(land, "cell_id")
                 .withColumn("elevation", F.coalesce("_z_ign", "elevation")).drop("_z_ign"))
        sea = n_all - meteo.select("cell_id").distinct().count()
        log.info("masque terre/mer IGN : %d cellules en mer exclues sur %d", sea, n_all)
    ch = cell_hours(meteo, start, horizon_h).cache()
    hours_e = sorted(r[0] for r in ch.select("ts_epoch").distinct().collect())
    if not hours_e:
        raise RuntimeError(f"beacon : aucune heure Open-Meteo dans [{start}, +{horizon_h} h]")
    hours = [datetime.fromtimestamp(e, tz=timezone.utc) for e in hours_e]
    step(3, "heures", debut=hours[0].isoformat(), heures=len(hours), cellules=meteo.count())

    cells = ch.select("cell_id", "lat", "lon").distinct()
    depts = cell_departments(cells, anfr)
    ch = ch.join(depts, "cell_id", "left")
    ch = vigilance_by_hour(ch, vig, vig_slots)
    step(4, "département + vigilance", sans_departement=depts.where(F.col("department").isNull()).count())

    t0 = time.time()
    rows, moon_illum, bad = compute_bodies(hours, sats, stars, eph, sun_moon=sun_moon)
    bodies = spark.createDataFrame(rows, BODY_SCHEMA)
    illum = spark.createDataFrame(
        [(e, round(v * 100, 1)) for e, v in moon_illum.items()], "ts_epoch long, moon_illum_pct double"
    )
    step(5, "positions Soleil/Lune/satellites/étoiles", corps=len(rows), satellites=len(sats) - bad,
         ignores=bad, etoiles=len(stars), duree=f"{time.time() - t0:.1f}s")

    sky = sky_summary(look_angles(ch, bodies))
    step(6, "élévations topocentriques", lignes=f"{ch.count() * (len(rows) // max(len(hours), 1))}")

    if arcep is None:
        arcep = spark.createDataFrame([], "cell_id string, operateurs_4g array<string>, "
                                          "n_operateurs_4g int, zone_blanche_arcep boolean")
    out = decide(
        ch.join(sky, ["cell_id", "ts_epoch"], "left").join(F.broadcast(illum), "ts_epoch", "left")
        .join(F.broadcast(arcep), "cell_id", "left")
    )
    out = out.select(
        "cell_id", "lat", "lon", "elevation_m", "department", "dist_support_km",
        "ts_utc", ((F.col("ts_epoch") - int(start.timestamp())) / 3600).cast("int").alias("hour_offset"),
        "status", "reasons", "meteo_status",
        "temperature_c", "precip_mm", "precip_prob_pct", "wind_kmh", "gusts_kmh",
        "cloud_pct", "visibility_m", "weather_code",
        "vigilance_level", "vigilance_color",
        F.round("sun_elev_deg", 1).alias("sun_elev_deg"), "is_night", "is_dark",
        F.round("moon_elev_deg", 1).alias("moon_elev_deg"), "moon_illum_pct",
        "sat_link", "sat_leo_visible", "sat_globalstar_visible", "sat_iridium_visible",
        "sat_geo_visible", F.round("leo_best_elev_deg", 1).alias("leo_best_elev_deg"),
        F.round("geo_best_elev_deg", 1).alias("geo_best_elev_deg"), "geo_best_name",
        F.round("polaris_elev_deg", 1).alias("polaris_elev_deg"),
        F.round("polaris_az_deg", 1).alias("polaris_az_deg"),
        "stars_visible_n", "stars_reperes", "sky_navigation_ok",
        F.col("operateurs_4g").alias("arcep_operateurs_4g"),
        F.col("n_operateurs_4g").alias("arcep_n_operateurs_4g"),
        F.col("zone_blanche_arcep").alias("zone_blanche_arcep"),
        F.lit(run_ts).alias("ingest_ts"),
        F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds")).alias("combined_at"),
    )
    return out, {"hours": len(hours), "satellites": len(sats) - bad, "stars": len(stars), "sea_cells": sea}


def write_delta(df: DataFrame, dest: str, ingest_ts: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ingest_ts = '{ingest_ts}'")
        .option("mergeSchema", "true")      # nouvelles colonnes (ARCEP…) ajoutées sans casser la table
        .partitionBy("ingest_ts")
        .save(dest)
    )


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    from skyfield.api import load_file

    t_start = time.time()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    dest = f"{root}/{LAYER_USAGE}/{API}/{ENTITY}"

    own_spark = spark is None
    spark = spark or build_spark(app_name="combine-beacon")
    try:
        meteo = read_formatted(spark, root, "openmeteo", ingest_ts)
        try:
            arcep = latest(spark.read.format("delta").load(f"{root}/{LAYER_USAGE}/arcep/cells_coverage"),
                           ingest_ts, "arcep_cells").select("cell_id", "operateurs_4g", "n_operateurs_4g",
                                                            "zone_blanche_arcep")
        except Exception as exc:  # croisement ARCEP absent : colonnes vides
            log.warning("couverture ARCEP indisponible : %s", exc)
            arcep = None
        try:
            ign = read_formatted(spark, root, "ign", ingest_ts).select("cell_id", "center_z")
        except Exception as exc:  # IGN absent : on garde toutes les cellules (comportement précédent)
            log.warning("IGN indisponible, pas de masque terre/mer : %s", exc)
            ign = None
        anfr = read_formatted(spark, root, "anfr", ingest_ts)
        vig = read_formatted(spark, root, "vigilance", ingest_ts)
        try:  # même bulletin que `vig`, sinon repli sur la couleur max de la journée
            vig_ts = vig.select("ingest_ts").first()[0]
            vig_slots = (spark.read.format("delta").load(f"{root}/{LAYER_FMT}/vigilance/creneaux")
                         .where(F.col("ingest_ts") == vig_ts))
            n_slots = vig_slots.count()
        except Exception as exc:
            log.warning("créneaux de vigilance indisponibles : %s", str(exc)[:200])
            n_slots = 0
        if n_slots == 0:
            log.warning("vigilance : couleur max de la journée utilisée pour toutes les heures")
            vig_slots = None
        log.info("vigilance : %d créneaux horaires", n_slots)
        all_sats = [r.asDict() for r in read_formatted(spark, root, "celestrak", ingest_ts).collect()]
        sats = [r for r in all_sats if usable_satellite(r)]
        if len(sats) < len(all_sats):
            log.info("satellites exclus (débris / orbite incohérente) : %s",
                     ", ".join(str(r.get("object_name")) for r in all_sats if not usable_satellite(r)))
        vz = read_formatted(spark, root, "vizier", ingest_ts)
        # 33 repères de navigation (liste de l'ingestion VizieR) ; repli : étoiles V < 2
        stars_df = vz.where(F.col("hip").isin(list(NAV_STARS)))
        if stars_df.limit(1).count() == 0:
            stars_df = vz.where(F.col("vmag") < 2.0)
        stars = [
            {"hip": r["hip"], "name": NAV_STARS.get(r["hip"], (r["nav_name"] or f"HIP {r['hip']}",))[0],
             "ra_deg": r["ra_deg"],
             "dec_deg": r["dec_deg"], "vmag": r["vmag"] if r["vmag"] is not None else 9.0}
            for r in stars_df.select("hip", "nav_name", "ra_deg", "dec_deg", "vmag").collect()
            if r["ra_deg"] is not None and r["dec_deg"] is not None
        ]
        jpl = read_formatted(spark, root, "jpl", ingest_ts).first()
        step(1, "lecture formatted", satellites=len(sats), etoiles=len(stars),
             de421=f"{jpl['coverage_start']}..{jpl['coverage_end']}" if jpl else "?")
        if not sats or not stars:
            raise RuntimeError(f"beacon : satellites={len(sats)} étoiles={len(stars)}")

        run_day = datetime.strptime(ingest_ts, "%Y%m%dT%H%M%SZ").date().isoformat()
        if jpl and jpl["coverage_end"] and str(jpl["coverage_end"]) < run_day:
            raise RuntimeError(f"beacon : DE421 ne couvre plus {run_day} (fin {jpl['coverage_end']})")
        bsp = find_ephemeris(ingest_ts)
        eph = load_file(bsp)
        step(2, "éphéméride", fichier=bsp)

        out, info = combine(spark, meteo, anfr, vig, sats, stars, eph, ingest_ts, ign=ign, arcep=arcep,
                            vig_slots=vig_slots)
        out = out.cache()
        n = out.count()
        if n == 0:
            raise RuntimeError("beacon : 0 ligne")
        write_delta(out, dest, ingest_ts)

        counts = {r["status"]: r["count"] for r in out.groupBy("status").count().collect()}
        q = out.agg(
            F.countDistinct("cell_id").alias("cells"),
            F.sum(F.col("department").isNull().cast("int")).alias("no_dept"),
            F.sum(F.col("vigilance_level").isNull().cast("int")).alias("no_vig"),
            F.sum((~F.col("sat_link")).cast("int")).alias("no_sat"),
            F.avg("sat_leo_visible").alias("leo_avg"),
        ).first()
        step(7, "écriture Delta", lignes=n, destination=dest)
        log.info(
            "bilan %s | %s",
            bar(1, 1),
            kv(source=API, statut="ok", run=ingest_ts, lignes=n, cellules=q["cells"],
               heures=info["hours"], en_mer_exclues=info["sea_cells"], go=counts.get("GO", 0), prudence=counts.get("PRUDENCE", 0),
               no_go=counts.get("NO_GO", 0), sans_dept=q["no_dept"], sans_vigilance=q["no_vig"],
               sans_satellite=q["no_sat"], leo_moy=f"{(q['leo_avg'] or 0):.1f}",
               duree=f"{time.time() - t_start:.0f}s"),
        )
        return {
            "destination": dest,
            "ingest_ts": ingest_ts,
            "rows_usage": n,
            "cells": q["cells"],
            "hours": info["hours"],
            "sea_cells_excluded": info["sea_cells"],
            "status_counts": counts,
            "rows_without_department": q["no_dept"],
            "rows_without_satellite": q["no_sat"],
        }
    finally:
        if own_spark:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Combination Beacon formatted → usage/beacon/cells_hourly")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261217T110433Z)")
    a = ap.parse_args()
    log.info("terminé : %s", run(ingest_ts=a.ingest_ts))


if __name__ == "__main__":
    main()
