"""
Rapport qualité des données (bonus « Data quality ») → Elasticsearch data-quality.

Deux tâches :
    quality_gate    entre formatted et usage : contrôle les 8 sources ; si un contrôle bloquant (BLOCKING)
                    échoue, le run s'arrête avant les croisements et le résultat n'est pas publié ;
    quality_report  en fin de DAG : relit formatted (8 sources) et usage (Beacon, relief IGN, ARCEP).

Chaque contrôle donne 1 document :
    source, couche, contrôle, valeur mesurée, seuils, statut ok / warn / fail, message
    _id = <run>:<source>:<contrôle>   → relancer le même run écrase le rapport (idempotent)

Les ingestions bloquent aussi sur les erreurs graves (lot vide, champ manquant, altitude impossible…).
Le rapport final ne casse pas le DAG ; QUALITY_FAIL_ON_ERROR=true le fait échouer dès qu'un contrôle
est en « fail ».
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri

log = logging.getLogger("quality_report")

INDEX_NAME = "data-quality"
ORDER = {"ok": 0, "warn": 1, "fail": 2}

# Emprise France métropolitaine + Corse (contrôle des coordonnées)
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 41.0, 51.5, -5.6, 9.9


# ------------------------------------------------------------------ logs (barre + clé=valeur)
def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


# ------------------------------------------------------------------ règle élémentaire
def chk(source: str, layer: str, name: str, value, *, ok=None, warn=None, expect: str, msg: str = "") -> dict:
    """ok / warn : prédicats sur la valeur. Valeur None (impossible à mesurer) → fail."""
    if value is None:
        status = "fail"
    elif ok(value):
        status = "ok"
    elif warn is not None and warn(value):
        status = "warn"
    else:
        status = "fail"
    if isinstance(value, float):
        value = round(value, 3)
    return {"source": source, "layer": layer, "check": name, "value": value,
            "expected": expect, "status": status, "message": msg}


def pct(part, total) -> float | None:
    return None if not total else 100.0 * float(part or 0) / float(total)


def latest(df: DataFrame, run_ts: str) -> tuple[DataFrame, str | None]:
    parts = sorted(r[0] for r in df.select("ingest_ts").distinct().collect() if r[0])
    ok = [p for p in parts if p <= run_ts] or parts
    if not ok:
        return df.limit(0), None
    return df.where(F.col("ingest_ts") == ok[-1]), ok[-1]


def age_days(ts: str | None, run_ts: str) -> float | None:
    if not ts:
        return None
    a = datetime.strptime(ts, "%Y%m%dT%H%M%SZ")
    b = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ")
    return (b - a).total_seconds() / 86400.0


def in_france(lat="lat", lon="lon"):
    return F.col(lat).between(LAT_MIN, LAT_MAX) & F.col(lon).between(LON_MIN, LON_MAX)


def freshness(source: str, part: str | None, run_ts: str, max_days: float, warn_days: float | None = None) -> dict:
    d = age_days(part, run_ts)
    return chk(source, "formatted", "fraicheur_partition_jours", d,
               ok=lambda v: v <= max_days,
               warn=(lambda v: v <= warn_days) if warn_days else None,
               expect=f"<= {max_days} j" + (f" (warn <= {warn_days} j)" if warn_days else ""),
               msg=f"partition {part}")


# ------------------------------------------------------------------ règles par source
def q_anfr(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "anfr", "formatted"
    a = df.agg(
        F.count("*").alias("n"),
        F.sum((F.col("lat").isNull() | F.col("lon").isNull()).cast("int")).alias("no_coord"),
        F.sum((~in_france()).cast("int")).alias("out"),
        F.countDistinct("support_id").alias("supports"),
        F.sum((F.col("generation") == "4G").cast("int")).alias("g4"),
        F.sum((F.col("generation") == "5G").cast("int")).alias("g5"),
        F.sum(F.col("department").isNull().cast("int")).alias("no_dept"),
    ).first()
    return [
        freshness(s, part, run_ts, 1.5, 7),
        chk(s, L, "lignes", a["n"], ok=lambda v: v >= 500_000, warn=lambda v: v >= 100_000,
            expect=">= 500 000 (France entière, 2G-5G)"),
        chk(s, L, "supports_distincts", a["supports"], ok=lambda v: v >= 50_000, warn=lambda v: v >= 10_000,
            expect=">= 50 000"),
        chk(s, L, "pct_sans_coordonnees", pct(a["no_coord"], a["n"]), ok=lambda v: v < 0.5, warn=lambda v: v < 5,
            expect="< 0,5 %"),
        chk(s, L, "pct_hors_france", pct(a["out"], a["n"]), ok=lambda v: v < 1, warn=lambda v: v < 5,
            expect="< 1 % (DOM exclus de l'emprise)"),
        chk(s, L, "pct_sans_departement", pct(a["no_dept"], a["n"]), ok=lambda v: v < 0.5, warn=lambda v: v < 5,
            expect="< 0,5 %"),
        chk(s, L, "lignes_4G", a["g4"], ok=lambda v: v > 0, expect="> 0 (base des zones blanches)"),
        chk(s, L, "lignes_5G", a["g5"], ok=lambda v: v > 0, warn=lambda v: True, expect="> 0"),
    ]


def q_openmeteo(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "openmeteo", "formatted"
    temp = F.explode_outer("temperature_2m")
    a = df.agg(
        F.count("*").alias("n"),
        F.countDistinct("cell_id").alias("cells"),
        F.min(F.size("hourly_time")).alias("h_min"),
        F.sum((~in_france()).cast("int")).alias("out"),
    ).first()
    t = df.select(temp.alias("t")).agg(
        F.count("*").alias("n"),
        F.sum(F.col("t").isNull().cast("int")).alias("null"),
        F.min("t").alias("tmin"), F.max("t").alias("tmax"),
    ).first()
    g = df.select(F.explode_outer("wind_gusts_10m").alias("g")).agg(
        F.count("*").alias("n"), F.sum(F.col("g").isNull().cast("int")).alias("null"), F.max("g").alias("gmax"),
    ).first()
    v = df.select(F.explode_outer("visibility").alias("v")).agg(
        F.count("*").alias("n"), F.sum(F.col("v").isNull().cast("int")).alias("null"),
    ).first()
    return [
        freshness(s, part, run_ts, 0.5, 1),
        chk(s, L, "cellules", a["cells"], ok=lambda x: x >= 1_000, warn=lambda x: x >= 100,
            expect=">= 1 000 cellules zone blanche"),
        chk(s, L, "doublons_cellule", (a["n"] or 0) - (a["cells"] or 0), ok=lambda x: x == 0, expect="0"),
        chk(s, L, "heures_par_cellule_min", a["h_min"], ok=lambda x: x >= 24, warn=lambda x: x >= 12,
            expect=">= 24 h de prévision"),
        chk(s, L, "pct_cellules_hors_france", pct(a["out"], a["n"]), ok=lambda x: x == 0, expect="0 %"),
        chk(s, L, "pct_temperature_nulle", pct(t["null"], t["n"]), ok=lambda x: x < 1, warn=lambda x: x < 10,
            expect="< 1 %"),
        chk(s, L, "temperature_plausible_c", None if t["tmin"] is None else f"{t['tmin']}..{t['tmax']}",
            ok=lambda _: -45 <= t["tmin"] and t["tmax"] <= 48, expect="entre -45 et 48 °C"),
        chk(s, L, "pct_rafales_nulles", pct(g["null"], g["n"]), ok=lambda x: x < 1, warn=lambda x: x < 10,
            expect="< 1 %"),
        chk(s, L, "rafales_max_kmh", g["gmax"], ok=lambda x: 0 <= x <= 250, expect="0 à 250 km/h"),
        chk(s, L, "pct_visibilite_nulle", pct(v["null"], v["n"]), ok=lambda x: x < 1, warn=lambda x: x < 20,
            expect="< 1 % (champ best_match)"),
    ]


def q_vigilance(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "vigilance", "formatted"
    j = df.where((F.col("echeance") == "J") & (F.length("domain_id") <= 2))
    a = df.agg(
        F.count("*").alias("n"),
        F.sum((~F.col("max_color_id").between(1, 4)).cast("int")).alias("bad_color"),
        F.max("product_datetime").alias("prod"),
    ).first()
    depts = j.select("domain_id").distinct().count()
    prod_age_h = None
    if a["prod"]:
        prod = datetime.fromisoformat(str(a["prod"]).replace("Z", "+00:00"))
        run = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
        prod_age_h = (run - prod).total_seconds() / 3600
    return [
        freshness(s, part, run_ts, 1, 2),
        chk(s, L, "departements_echeance_J", depts, ok=lambda x: x >= 94, warn=lambda x: x >= 80,
            expect=">= 94 départements (métropole + Corse)"),
        chk(s, L, "couleurs_hors_1_4", a["bad_color"], ok=lambda x: x == 0, expect="0"),
        chk(s, L, "age_carte_heures", prod_age_h, ok=lambda x: x <= 30, warn=lambda x: x <= 54,
            expect="<= 30 h (carte du matin)"),
    ]


def q_arcep(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "arcep", "formatted"
    # 4G data trimestrielle, 2G3G voix semestrielle : deux trimestres différents sont normaux ENTRE produits,
    # mais les quatre opérateurs d'un même produit doivent être comparés au même trimestre
    per_product = [r["q"] for r in df.groupBy("product").agg(F.countDistinct("quarter").alias("q")).collect()]
    a = df.agg(
        F.count("*").alias("n"),
        F.countDistinct("operator").alias("ops"),
        F.countDistinct("product").alias("prods"),
        F.sum((F.col("size_bytes") <= 0).cast("int")).alias("empty"),
        F.sum("size_bytes").alias("bytes"),
    ).first()
    return [
        freshness(s, part, run_ts, 100, 190),
        chk(s, L, "fichiers", a["n"], ok=lambda x: x == 8, warn=lambda x: x >= 4, expect="8 (4 opérateurs x 2 produits)"),
        chk(s, L, "operateurs", a["ops"], ok=lambda x: x == 4, expect="4 (OF, SFR0, FREE, BOUY)"),
        chk(s, L, "trimestres_par_produit_max", max(per_product, default=None), ok=lambda x: x == 1,
            expect="1 (même trimestre pour les 4 opérateurs)"),
        chk(s, L, "fichiers_vides", a["empty"], ok=lambda x: x == 0, expect="0"),
        chk(s, L, "taille_go", (a["bytes"] or 0) / 1e9, ok=lambda x: x >= 1, warn=lambda x: x > 0, expect=">= 1 Go"),
    ]


def q_celestrak(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "celestrak", "formatted"
    run = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ")
    ep = F.to_timestamp("epoch")
    # CelesTrak renvoie aussi des étages de fusée et des débris (« INMARSAT 2-F2 R/B(PAM-D) ») : gardés dans
    # formatted, écartés par combine_beacon → pas une erreur de donnée
    real = ~F.col("object_name").rlike(r"R/B|\bDEB\b")
    a = df.agg(
        F.count("*").alias("n"),
        F.countDistinct("norad_cat_id").alias("uniq"),
        F.sum((real & (F.col("orbit") == "LEO") & ~F.col("mean_motion").between(11.0, 16.5)).cast("int")).alias("bad_leo"),
        F.sum((real & (F.col("orbit") == "GEO") & ~F.col("mean_motion").between(0.9, 1.1)).cast("int")).alias("bad_geo"),
        F.percentile_approx((F.lit(run).cast("timestamp").cast("long") - ep.cast("long")) / 86400.0, 0.5).alias("age_med"),
        F.sum((F.col("group") == "globalstar").cast("int")).alias("gs"),
        F.sum((F.col("group") == "iridium-NEXT").cast("int")).alias("ir"),
        F.sum((F.col("orbit") == "GEO").cast("int")).alias("geo"),
    ).first()
    return [
        freshness(s, part, run_ts, 1, 3),
        chk(s, L, "satellites", a["n"], ok=lambda x: x >= 100, warn=lambda x: x >= 50, expect=">= 100"),
        chk(s, L, "doublons_norad", (a["n"] or 0) - (a["uniq"] or 0), ok=lambda x: x == 0, expect="0"),
        chk(s, L, "globalstar", a["gs"], ok=lambda x: x >= 20, expect=">= 20"),
        chk(s, L, "iridium", a["ir"], ok=lambda x: x >= 60, expect=">= 60"),
        chk(s, L, "geo_inmarsat_alphasat", a["geo"], ok=lambda x: x >= 4, expect=">= 4"),
        chk(s, L, "orbites_incoherentes", (a["bad_leo"] or 0) + (a["bad_geo"] or 0), ok=lambda x: x == 0,
            warn=lambda x: x <= 5,
            expect="0 (révolutions/jour LEO 11-16,5 / GEO 0,9-1,1, hors étages de fusée ; warn <= 5, écartés par Beacon)"),
        chk(s, L, "age_median_orbites_jours", a["age_med"], ok=lambda x: x <= 3, warn=lambda x: x <= 7,
            expect="<= 3 j (SGP4 se dégrade ensuite)"),
    ]


def q_vizier(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "vizier", "formatted"
    a = df.agg(
        F.count("*").alias("n"),
        F.countDistinct("hip").alias("uniq"),
        F.sum(F.col("nav_name").isNotNull().cast("int")).alias("nav"),
        F.sum((F.col("hip") == 11767).cast("int")).alias("polaris"),
        F.sum((F.col("ra_deg").isNull() | F.col("dec_deg").isNull()).cast("int")).alias("no_pos"),
        F.sum((~F.col("ra_deg").between(0, 360) | ~F.col("dec_deg").between(-90, 90)).cast("int")).alias("bad_pos"),
    ).first()
    return [
        freshness(s, part, run_ts, 400),
        chk(s, L, "etoiles", a["n"], ok=lambda x: x >= 200, warn=lambda x: x >= 33, expect=">= 200 (V < 3 + repères)"),
        chk(s, L, "doublons_hip", (a["n"] or 0) - (a["uniq"] or 0), ok=lambda x: x == 0, expect="0"),
        chk(s, L, "reperes_nommes", a["nav"], ok=lambda x: x == 33, warn=lambda x: x >= 20, expect="33 repères de navigation"),
        chk(s, L, "polaris_presente", a["polaris"], ok=lambda x: x == 1, expect="1 (repère du nord)"),
        chk(s, L, "positions_manquantes_ou_hors_bornes", (a["no_pos"] or 0) + (a["bad_pos"] or 0),
            ok=lambda x: x == 0, expect="0"),
    ]


def q_jpl(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "jpl", "formatted"
    r = df.first()
    if r is None:
        return [chk(s, L, "catalogue", None, ok=lambda _: True, expect="1 ligne", msg="table vide")]
    day = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ").date().isoformat()
    bodies = set(r["bodies"] or [])
    return [
        freshness(s, part, run_ts, 400),
        chk(s, L, "couverture_inclut_run", f"{r['coverage_start']}..{r['coverage_end']}",
            ok=lambda _: str(r["coverage_start"]) <= day <= str(r["coverage_end"]), expect=f"contient {day}"),
        chk(s, L, "annees_restantes", r["years_left"], ok=lambda x: x >= 5, warn=lambda x: x >= 1, expect=">= 5 ans"),
        chk(s, L, "corps_soleil_terre_lune", ",".join(str(b) for b in sorted({10, 301, 399} & bodies)),
            ok=lambda _: {10, 301, 399} <= bodies, expect="10 (Soleil), 301 (Lune), 399 (Terre)"),
        chk(s, L, "taille_mo", (r["bytes"] or 0) / 1e6, ok=lambda x: 15 <= x <= 20, expect="~16,8 Mo (de421.bsp)"),
    ]


def q_ign(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "ign", "formatted"
    a = df.agg(
        F.count("*").alias("n"),
        F.sum(F.col("center_z").isNull().cast("int")).alias("no_z"),
        F.min("center_z").alias("zmin"), F.max("center_z").alias("zmax"),
        F.sum((~in_france()).cast("int")).alias("out"),
    ).first()
    return [
        freshness(s, part, run_ts, 1.5, 7),
        chk(s, L, "cellules", a["n"], ok=lambda x: x >= 1_000, warn=lambda x: x >= 100,
            expect=">= 1 000 (cellules zone blanche, comme Open-Meteo)"),
        chk(s, L, "pct_cellules_en_mer", pct(a["no_z"], a["n"]), ok=lambda x: x < 35, warn=lambda x: x < 50,
            expect="< 35 % (pas d'altitude IGN = mer : contour France grossier, exclues par Beacon)"),
        chk(s, L, "altitude_plausible_m", None if a["zmin"] is None else f"{a['zmin']}..{a['zmax']}",
            ok=lambda _: -50 <= a["zmin"] and a["zmax"] <= 4900, expect="entre -50 et 4 900 m"),
        chk(s, L, "pct_hors_france", pct(a["out"], a["n"]), ok=lambda x: x == 0, expect="0 %"),
    ]


def q_beacon(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "beacon", "usage"
    a = df.agg(
        F.count("*").alias("n"),
        F.countDistinct("cell_id").alias("cells"),
        F.countDistinct("ts_utc").alias("hours"),
        F.sum(F.col("department").isNull().cast("int")).alias("no_dept"),
        F.sum(F.col("vigilance_level").isNull().cast("int")).alias("no_vig"),
        F.sum(F.col("sun_elev_deg").isNull().cast("int")).alias("no_sun"),
        F.sum((~F.col("sat_link")).cast("int")).alias("no_sat"),
        F.sum((F.col("status") == "NO_GO").cast("int")).alias("nogo"),
        F.max("dist_support_km").alias("dmax"),
        F.countDistinct(F.when(F.col("elevation_m") <= 0, F.col("cell_id"))).alias("sea"),
        F.sum((F.col("polaris_elev_deg") - F.col("lat")).between(-2, 2).cast("int")).alias("polaris_ok"),
    ).first()
    expected = (a["cells"] or 0) * (a["hours"] or 0)
    return [
        chk(s, L, "lignes_vs_cellules_x_heures", f"{a['n']} / {expected}", ok=lambda _: a["n"] == expected and a["n"] > 0,
            expect="lignes = cellules x heures (aucun trou)"),
        chk(s, L, "pct_sans_departement", pct(a["no_dept"], a["n"]), ok=lambda x: x == 0, warn=lambda x: x < 2,
            expect="0 %"),
        chk(s, L, "pct_sans_vigilance", pct(a["no_vig"], a["n"]), ok=lambda x: x == 0, warn=lambda x: x < 5,
            expect="0 %"),
        chk(s, L, "pct_sans_position_soleil", pct(a["no_sun"], a["n"]), ok=lambda x: x == 0, expect="0 %"),
        chk(s, L, "pct_sans_satellite", pct(a["no_sat"], a["n"]), ok=lambda x: x < 1, warn=lambda x: x < 10,
            expect="< 1 % (heures sans satellite d'urgence visible)"),
        chk(s, L, "pct_no_go", pct(a["nogo"], a["n"]), ok=lambda x: x < 40, warn=lambda x: x < 70,
            expect="< 40 % (au-delà : seuils à revoir ou épisode météo)"),
        chk(s, L, "cellules_altitude_nulle", a["sea"], ok=lambda x: x <= 5, warn=lambda x: x <= 50,
            expect="<= 5 (masque terre/mer IGN appliqué ; polders / marais littoraux tolérés)"),
        chk(s, L, "distance_antenne_max_km", a["dmax"], ok=lambda x: x <= 60, warn=lambda x: x <= 120,
            expect="<= 60 km (département = antenne la plus proche)"),
        chk(s, L, "pct_polaris_egale_latitude", pct(a["polaris_ok"], a["n"]), ok=lambda x: x >= 99,
            expect=">= 99 % (hauteur Polaris ≈ latitude à 2° près : contrôle astronomique)"),
    ]


def q_ign_relief(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "ign_relief", "usage"
    land = df.where(F.col("center_z").isNotNull())          # cellules en mer : pas de relief attendu
    a = land.agg(F.count("*").alias("n"), F.avg("fill_ratio").alias("fill"),
                 F.sum((F.col("terrain_class") == "unknown").cast("int")).alias("unk")).first()
    return [
        chk(s, L, "cellules_terre", a["n"], ok=lambda x: x >= 1_000, warn=lambda x: x > 0, expect=">= 1 000 (zones blanches à terre)"),
        chk(s, L, "remplissage_moyen", a["fill"], ok=lambda x: x >= 0.95, warn=lambda x: x >= 0.8,
            expect=">= 0,95 (points altimétriques valides, cellules à terre)"),
        chk(s, L, "pct_terrain_inconnu", pct(a["unk"], a["n"]), ok=lambda x: x < 5, warn=lambda x: x < 20,
            expect="< 5 %"),
    ]


def q_arcep_cells(df: DataFrame, run_ts: str, part: str | None) -> list[dict]:
    s, L = "arcep_cells", "usage"
    a = df.agg(F.count("*").alias("n"), F.countDistinct("cell_id").alias("cells"),
               F.sum(F.col("zone_blanche_arcep").cast("int")).alias("conf"),
               F.countDistinct("arcep_partition").alias("parts")).first()
    return [
        chk(s, L, "cellules_croisees", a["cells"], ok=lambda x: x >= 1_000, warn=lambda x: x > 0,
            expect=">= 1 000 (toutes les cellules zone blanche)"),
        chk(s, L, "doublons_cellule", (a["n"] or 0) - (a["cells"] or 0), ok=lambda x: x == 0, expect="0"),
        chk(s, L, "pct_confirmees_par_arcep", pct(a["conf"], a["n"]), ok=lambda x: x >= 50, warn=lambda x: x >= 20,
            expect=">= 50 % (accord ANFR > 5 km / carte ARCEP « aucun opérateur 4G »)"),
    ]


SOURCES: list[tuple[str, str, Callable]] = [
    ("anfr", "formatted/anfr/antennes", q_anfr),
    ("openmeteo", "formatted/openmeteo/previsions", q_openmeteo),
    ("vigilance", "formatted/vigilance/cartes", q_vigilance),
    ("arcep", "formatted/arcep/couverture", q_arcep),
    ("celestrak", "formatted/celestrak/orbites", q_celestrak),
    ("vizier", "formatted/vizier/etoiles", q_vizier),
    ("jpl", "formatted/jpl/ephemerides", q_jpl),
    ("ign", "formatted/ign/altimetrie", q_ign),
    ("beacon", "usage/beacon/cells_hourly", q_beacon),
    ("ign_relief", "usage/ign/relief", q_ign_relief),
    ("arcep_cells", "usage/arcep/cells_coverage", q_arcep_cells),
]


# Contrôles bloquants entre formatted et usage : en « fail », le résultat Beacon serait faux.
# Les autres (fraîcheur, volumes un peu bas…) restent des avertissements visibles dans Kibana.
BLOCKING: dict[str, set[str]] = {
    "anfr": {"lignes", "lignes_4G", "pct_sans_coordonnees"},
    "openmeteo": {"cellules", "doublons_cellule", "heures_par_cellule_min", "pct_temperature_nulle",
                  "temperature_plausible_c", "pct_rafales_nulles", "rafales_max_kmh"},
    "vigilance": {"departements_echeance_J", "couleurs_hors_1_4"},
    "arcep": {"operateurs", "fichiers_vides"},
    "celestrak": {"satellites", "doublons_norad", "globalstar", "iridium", "orbites_incoherentes"},
    "vizier": {"etoiles", "doublons_hip", "polaris_presente", "positions_manquantes_ou_hors_bornes"},
    "jpl": {"couverture_inclut_run", "corps_soleil_terre_lune"},
    "ign": {"cellules", "altitude_plausible_m"},
}


def blocking_failures(results: list[dict]) -> list[str]:
    """Contrôles bloquants en échec ; une table illisible bloque toujours."""
    return sorted(f"{r['source']}.{r['check']} = {r['value']} (attendu {r['expected']})" for r in results
                  if r["status"] == "fail"
                  and (r["check"] == "table_lisible" or r["check"] in BLOCKING.get(r["source"], ())))


# ------------------------------------------------------------------ Elasticsearch
PROPS = {
    "@timestamp": {"type": "date"},
    "run": {"type": "keyword"},
    "partition": {"type": "keyword"},
    "source": {"type": "keyword"},
    "layer": {"type": "keyword"},
    "check": {"type": "keyword"},
    "status": {"type": "keyword"},
    "status_rank": {"type": "integer"},
    "value_num": {"type": "double"},
    "value": {"type": "keyword"},
    "expected": {"type": "keyword"},
    "message": {"type": "text"},
    "indexed_at": {"type": "date"},
}


def to_es(results: list[dict], run_ts: str) -> int:
    from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json

    es = es_url()
    http_json("PUT", f"{es}/_index_template/{INDEX_NAME}", {
        "index_patterns": [f"{INDEX_NAME}*"], "priority": 300,
        "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                     "mappings": {"properties": PROPS}},
    })
    run_iso = datetime.strptime(run_ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    docs = []
    for r in results:
        v = r["value"]
        docs.append((f"{run_ts}:{r['source']}:{r['check']}", {
            "@timestamp": run_iso, "run": run_ts, "partition": r.get("partition"),
            "source": r["source"], "layer": r["layer"], "check": r["check"],
            "status": r["status"], "status_rank": ORDER[r["status"]],
            "value_num": float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None,
            "value": None if v is None else str(v),
            "expected": r["expected"], "message": r["message"], "indexed_at": now,
        }))
    n = bulk_index(es, INDEX_NAME, docs)
    http_json("POST", f"{es}/{INDEX_NAME}/_refresh")
    ensure_data_view(title="Qualité des données (contrôles par run)", index_pattern=f"{INDEX_NAME}*",
                     data_view_id=INDEX_NAME, name="Qualité des données (contrôles par run)")
    return n


# ------------------------------------------------------------------ exécution
def evaluate(spark: SparkSession, root: str, run_ts: str, sources=SOURCES) -> list[dict]:
    results: list[dict] = []
    for i, (name, path, rule) in enumerate(sources, start=1):
        t0 = time.time()
        try:
            base = spark.read.format("delta").load(f"{root}/{path}")
            df, part = latest(base, run_ts)
            rows = rule(df, run_ts, part)
        except Exception as exc:  # table absente / illisible = contrôle en échec, pas de crash
            part = None
            rows = [chk(name, path.split("/")[0], "table_lisible", None, ok=lambda _: True,
                        expect="table Delta lisible", msg=str(exc)[:300])]
        for r in rows:
            r["partition"] = part
        results.extend(rows)
        worst = max((ORDER[r["status"]] for r in rows), default=0)
        log.info("[%d/%d] %s %s | %s", i, len(sources), bar(i - 1, len(sources), 10), name,
                 kv(controles=len(rows), ok=sum(r["status"] == "ok" for r in rows),
                    warn=sum(r["status"] == "warn" for r in rows), fail=sum(r["status"] == "fail" for r in rows),
                    pire=[k for k, v in ORDER.items() if v == worst][0], partition=part or "-",
                    duree=f"{time.time() - t0:.1f}s"))
        for r in rows:
            if r["status"] != "ok":
                log.warning("    %s %s.%s = %s (attendu %s) %s", r["status"].upper(), name, r["check"],
                            r["value"], r["expected"], r["message"])
    return results


def run(ingest_ts: str, spark: SparkSession | None = None, datalake_uri: str | None = None,
        index: bool = True) -> dict:
    t0 = time.time()
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    own = spark is None
    spark = spark or build_spark(app_name="quality-report")
    try:
        results = evaluate(spark, root, ingest_ts)
    finally:
        if own:
            spark.stop()

    counts = {k: sum(r["status"] == k for r in results) for k in ORDER}
    n = to_es(results, ingest_ts) if index else 0
    failed = sorted({f"{r['source']}.{r['check']}" for r in results if r["status"] == "fail"})
    log.info("bilan %s | %s", bar(1, 1), kv(source="qualite", statut="fail" if failed else "ok", run=ingest_ts,
                                            controles=len(results), ok=counts["ok"], warn=counts["warn"],
                                            fail=counts["fail"], index=INDEX_NAME if index else "-", docs=n,
                                            duree=f"{time.time() - t0:.0f}s"))
    if failed and os.getenv("QUALITY_FAIL_ON_ERROR", "false").lower() in {"1", "true", "yes"}:
        raise RuntimeError(f"qualité : {len(failed)} contrôle(s) en échec : {', '.join(failed)}")
    return {"run": ingest_ts, "checks": len(results), "status_counts": counts, "failed": failed, "docs_indexed": n}


def run_gate(ingest_ts: str, spark: SparkSession | None = None, datalake_uri: str | None = None,
             index: bool = True) -> dict:
    """Barrière formatted → usage : contrôle les 8 sources avant les croisements.
    Le DAG met la tâche en échec si « blocking » n'est pas vide ; les résultats sont indexés dans tous les cas."""
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    own = spark is None
    spark = spark or build_spark(app_name="quality-gate")
    try:
        results = evaluate(spark, root, ingest_ts, [s for s in SOURCES if s[1].startswith("formatted/")])
    finally:
        if own:
            spark.stop()
    n = to_es(results, ingest_ts) if index else 0
    blocking = blocking_failures(results)
    counts = {k: sum(r["status"] == k for r in results) for k in ORDER}
    log.info("barrière qualité : %s", kv(run=ingest_ts, controles=len(results), **counts, bloquants=len(blocking)))
    for b in blocking:
        log.error("    BLOQUANT %s", b)
    return {"run": ingest_ts, "checks": len(results), "status_counts": counts, "blocking": blocking, "docs_indexed": n}


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Rapport qualité formatted + usage → ES data-quality")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261217T110433Z)")
    ap.add_argument("--no-index", action="store_true", help="contrôles seulement (pas d'envoi ES)")
    ap.add_argument("--gate", action="store_true", help="contrôles bloquants formatted → usage seulement")
    a = ap.parse_args()
    if a.gate:
        res = run_gate(a.ingest_ts, index=not a.no_index)
        print("BARRIÈRE :", res)
        raise SystemExit(1 if res["blocking"] else 0)
    log.info("terminé : %s", run(a.ingest_ts, index=not a.no_index))


if __name__ == "__main__":
    main()
