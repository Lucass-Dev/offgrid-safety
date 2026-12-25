"""
Formatage ANFR : raw JSONL.gz → table Delta formatted/anfr/antennes.

Lecture  : hdfs://…/datalake/raw/anfr/antennes/<ingest_ts>/{2G,3G,4G,5G}.jsonl.gz
Écriture : hdfs://…/datalake/formatted/anfr/antennes (partition ingest_ts, overwrite idempotent)
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri
from formatting.common import resolve_raw_ts
from ingestion.lake_paths import table

log = logging.getLogger("format_anfr")

LAYER_RAW = "raw"
LAYER_FMT = "formatted"
API = "anfr"

# Emprise France métropolitaine + Corse (filtre de cohérence)
FR_LON_MIN, FR_LAT_MIN, FR_LON_MAX, FR_LAT_MAX = -5.3, 41.2, 9.7, 51.2


def _coord_expr(col_name: str):
    """Parse 'lat, lon' → struct(lat, lon) ; null si invalide."""
    cleaned = F.regexp_replace(F.trim(F.col(col_name).cast("string")), r"[\[\]]", "")
    parts = F.split(F.regexp_replace(cleaned, r"[;]", ","), r"\s*,\s*")
    lat = parts.getItem(0).cast("double")
    lon = parts.getItem(1).cast("double")
    return F.when(
        parts.isNotNull() & (F.size(parts) >= 2) & lat.isNotNull() & lon.isNotNull(),
        F.struct(lat.alias("lat"), lon.alias("lon")),
    )


def transform(df: DataFrame, ingest_ts: str) -> DataFrame:
    """Normalise colonnes, parse coords, types UTC ; drop sans lat/lon."""
    # Spark analyse le plan à l'avance : ne référencer que des colonnes présentes
    # (sinon UNRESOLVED_COLUMN, même dans un coalesce).
    coord_candidates = ("coordonnees", "coord", "Coordonnées")
    present = [c for c in coord_candidates if c in df.columns]
    if not present:
        raise RuntimeError(
            f"ANFR format : aucune colonne coords parmi {coord_candidates} "
            f"(reçu : {df.columns})"
        )
    coords = (
        _coord_expr(present[0])
        if len(present) == 1
        else F.coalesce(*[_coord_expr(c) for c in present])
    )

    out = (
        df.withColumn("_coords", coords)
        .select(
            F.col("adm_lb_nom").cast("string").alias("operator"),
            F.col("generation").cast("string").alias("generation"),
            F.col("statut").cast("string").alias("status"),
            F.col("sup_id").cast("long").alias("support_id"),
            F.col("sta_nm_dpt").cast("string").alias("department"),
            F.col("code_insee").cast("string").alias("insee_code"),
            F.col("sup_nm_haut").cast("double").alias("antenna_height_m"),
            F.to_timestamp(F.col("date_maj")).alias("updated_at"),
            F.col("_coords.lat").alias("lat"),
            F.col("_coords.lon").alias("lon"),
            F.lit(ingest_ts).alias("ingest_ts"),
            F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds")).alias(
                "formatted_at"
            ),
        )
        .where(F.col("lat").isNotNull() & F.col("lon").isNotNull())
        .where(
            (F.col("lat") >= FR_LAT_MIN)
            & (F.col("lat") <= FR_LAT_MAX)
            & (F.col("lon") >= FR_LON_MIN)
            & (F.col("lon") <= FR_LON_MAX)
        )
    )
    return out


def write_delta(df: DataFrame, dest: str, ingest_ts: str) -> None:
    """Écrit la partition ingest_ts (replaceWhere → idempotent)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ingest_ts = '{ingest_ts}'")
        .partitionBy("ingest_ts")
        .save(dest)
    )


def run(
    ingest_ts: str,
    spark: SparkSession | None = None,
    datalake_uri: str | None = None,
) -> dict:
    root = (datalake_uri or hdfs_datalake_uri()).rstrip("/")
    ingest_ts = resolve_raw_ts(API, ingest_ts)       # ANFR en panne : dernier relevé complet
    src = f"{root}/{LAYER_RAW}/{table(API)}/{ingest_ts}"
    dest = f"{root}/{LAYER_FMT}/{table(API)}"
    pattern = f"{src}/*.jsonl.gz"

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-anfr")
    try:
        log.info("lecture %s", pattern)
        raw = spark.read.json(pattern)
        n_raw = raw.count()
        if n_raw == 0:
            raise RuntimeError(f"ANFR format : aucun enregistrement dans {pattern}")

        formatted = transform(raw, ingest_ts)
        n_fmt = formatted.count()
        dropped = n_raw - n_fmt
        log.info(
            "ANFR : %d raw → %d formatted (drop coords/bbox=%d) → %s",
            n_raw,
            n_fmt,
            dropped,
            dest,
        )
        if n_fmt == 0:
            raise RuntimeError("ANFR format : 0 ligne après normalisation / filtre coords")

        write_delta(formatted, dest, ingest_ts)
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ingest_ts,
            "rows_raw": n_raw,
            "rows_formatted": n_fmt,
            "rows_dropped": dropped,
        }
    finally:
        if own_spark:
            try:
                spark.stop()
            except Exception as exc:
                log.warning("spark.stop() ignoré : %s", exc)


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Formatage ANFR raw → Delta")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261210T150000Z)")
    a = ap.parse_args()
    summary = run(ingest_ts=a.ingest_ts)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
