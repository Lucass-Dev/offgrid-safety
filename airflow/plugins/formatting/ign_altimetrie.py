"""
Formatage IGN altimétrie : raw batch_*.json.gz → table Delta formatted/ign/altimetrie.

Lecture  : hdfs://…/datalake/raw/ign/altimetrie/<ingest_ts>/batch_*.json.gz
Écriture : hdfs://…/datalake/formatted/ign/altimetrie (partition ingest_ts, overwrite idempotent)

Chaque fichier raw est un objet JSON (multiline) avec cells[] ; on explose 1 ligne / cellule.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("format_ign")

LAYER_RAW = "raw"
LAYER_FMT = "formatted"
API = "ign"


def transform(raw: DataFrame, ingest_ts: str) -> DataFrame:
    """Explose cells + types numériques ; conserve azimuths/distances du lot."""
    exploded = raw.select(
        F.col("azimuths_deg").cast("array<double>").alias("azimuths_deg"),
        F.col("distances_km").cast("array<double>").alias("distances_km"),
        F.explode_outer("cells").alias("cell"),
    )
    return exploded.select(
        F.col("cell.cell_id").cast("string").alias("cell_id"),
        F.col("cell.lat").cast("double").alias("lat"),
        F.col("cell.lon").cast("double").alias("lon"),
        F.col("cell.center_z").cast("double").alias("center_z"),
        F.col("cell.profiles").alias("profiles"),
        F.col("azimuths_deg"),
        F.col("distances_km"),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds")).alias(
            "formatted_at"
        ),
    ).where(F.col("cell_id").isNotNull())


def write_delta(df: DataFrame, dest: str, ingest_ts: str) -> None:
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
    src = f"{root}/{LAYER_RAW}/{table(API)}/{ingest_ts}"
    dest = f"{root}/{LAYER_FMT}/{table(API)}"
    pattern = f"{src}/batch_*.json.gz"

    own_spark = spark is None
    spark = spark or build_spark(app_name="format-ign")
    try:
        log.info("lecture %s", pattern)
        raw = spark.read.option("multiline", "true").json(pattern)
        if "cells" not in raw.columns:
            raise RuntimeError(
                f"IGN format : colonne 'cells' absente dans {pattern} "
                f"(colonnes={raw.columns})"
            )

        formatted = transform(raw, ingest_ts)
        n_fmt = formatted.count()
        log.info("IGN : %d cellules formatées → %s", n_fmt, dest)
        if n_fmt == 0:
            raise RuntimeError("IGN format : 0 cellule après explode")

        write_delta(formatted, dest, ingest_ts)
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ingest_ts,
            "rows_formatted": n_fmt,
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
    ap = argparse.ArgumentParser(description="Formatage IGN raw → Delta")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261210T150000Z)")
    a = ap.parse_args()
    summary = run(ingest_ts=a.ingest_ts)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
