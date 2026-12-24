"""
Combination (usage) — altimétrie IGN seule.

Lecture  : hdfs://…/datalake/formatted/ign/altimetrie  (partition ingest_ts)
Écriture : hdfs://…/datalake/usage/ign/relief (partition ingest_ts, overwrite idempotent)

À partir des profiles 36×9 (azimut × distance), calcule des KPI de relief
par cellule : couverture altimétrique, min/max/moyenne, amplitude, classe terrain.
Pas de jointure ANFR ici (demande explicite : uniquement altimétrie).
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri
from ingestion.lake_paths import table

log = logging.getLogger("combine_ign_relief")

LAYER_FMT = "formatted"
LAYER_USAGE = "usage"
API = "ign"
ENTITY = "relief"


def transform(formatted: DataFrame, ingest_ts: str) -> DataFrame:
    """Aplatit profiles → stats de relief par cellule."""
    flat_z = F.flatten(F.col("profiles"))
    valid_z = F.filter(flat_z, lambda z: z.isNotNull())

    n_points = F.size(flat_z)
    n_valid = F.size(valid_z)
    n_nodata = n_points - n_valid
    z_min = F.array_min(valid_z)
    z_max = F.array_max(valid_z)
    z_range = z_max - z_min
    # moyenne : somme / n_valid (évite avg sur array null-heavy)
    z_sum = F.aggregate(valid_z, F.lit(0.0), lambda acc, z: acc + z)
    z_mean = F.when(n_valid > 0, z_sum / n_valid.cast("double"))
    fill_ratio = F.when(n_points > 0, n_valid.cast("double") / n_points.cast("double"))

    # Classe terrain (heuristique pédagogique, altitudes en mètres)
    terrain_class = (
        F.when(n_valid == 0, F.lit("unknown"))
        .when(z_range < 50.0, F.lit("flat"))
        .when(z_range < 300.0, F.lit("hilly"))
        .otherwise(F.lit("mountainous"))
    )

    return formatted.select(
        F.col("cell_id").cast("string").alias("cell_id"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
        F.col("center_z").cast("double").alias("center_z"),
        n_points.alias("n_points"),
        n_valid.alias("n_valid"),
        n_nodata.alias("n_nodata"),
        fill_ratio.cast("double").alias("fill_ratio"),
        z_min.cast("double").alias("z_min"),
        z_max.cast("double").alias("z_max"),
        z_mean.cast("double").alias("z_mean"),
        z_range.cast("double").alias("z_range"),
        terrain_class.alias("terrain_class"),
        F.lit(ingest_ts).alias("ingest_ts"),
        F.lit(datetime.now(timezone.utc).isoformat(timespec="seconds")).alias(
            "combined_at"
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
    src = f"{root}/{LAYER_FMT}/{table(API)}"
    dest = f"{root}/{LAYER_USAGE}/{API}/{ENTITY}"

    own_spark = spark is None
    spark = spark or build_spark(app_name="combine-ign-relief")
    try:
        log.info("lecture Delta %s (ingest_ts=%s)", src, ingest_ts)
        formatted = (
            spark.read.format("delta")
            .load(src)
            .where(F.col("ingest_ts") == ingest_ts)
        )
        if formatted.limit(1).count() == 0:
            raise RuntimeError(
                f"IGN relief : aucune ligne formatted pour ingest_ts={ingest_ts} "
                f"(source={src})"
            )

        usage = transform(formatted, ingest_ts)
        n_rows = usage.count()
        log.info("IGN relief : %d cellules → %s", n_rows, dest)
        if n_rows == 0:
            raise RuntimeError("IGN relief : 0 ligne après agrégation")

        write_delta(usage, dest, ingest_ts)

        by_class = {
            row["terrain_class"]: row["count"]
            for row in usage.groupBy("terrain_class").count().collect()
        }
        return {
            "source": src,
            "destination": dest,
            "ingest_ts": ingest_ts,
            "rows_usage": n_rows,
            "terrain_class_counts": by_class,
        }
    finally:
        if own_spark:
            spark.stop()


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Combination IGN formatted → usage/relief")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261210T150000Z)")
    a = ap.parse_args()
    summary = run(ingest_ts=a.ingest_ts)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
