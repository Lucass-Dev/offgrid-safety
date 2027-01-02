"""
Preuve d'idempotence : compte les lignes d'un run dans chaque table du data lake.

Lancer avant puis après avoir relancé le même run : les nombres de lignes doivent être identiques
et la colonne « doublons » rester à 0 (chaque tâche remplace la partition ingest_ts de son run).

Usage (dans le conteneur airflow) :
    cd /opt/airflow/plugins && python -m quality.idempotence 20261224T070000Z
"""
from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from spark.session import build_spark, hdfs_datalake_uri

# table → colonnes qui identifient une ligne à l'intérieur d'un run (None : comptage seul)
TABLES = {
    "formatted/anfr/antennes": None,
    "formatted/openmeteo/previsions": ["cell_id"],
    "formatted/ign/altimetrie": ["cell_id"],
    "formatted/vigilance/cartes": None,
    "formatted/vigilance/creneaux": None,
    "formatted/celestrak/orbites": None,
    "usage/ign/relief": ["cell_id"],
    "usage/arcep/cells_coverage": ["cell_id"],
    "usage/beacon/cells_hourly": ["cell_id", "ts_utc"],
}


def count(spark, root: str, ingest_ts: str) -> list[tuple]:
    rows = []
    for table, key in TABLES.items():
        df = spark.read.format("delta").load(f"{root}/{table}").where(F.col("ingest_ts") == ingest_ts)
        n = df.count()
        rows.append((table, n, n - df.select(*key).distinct().count() if key else None))
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description="Lignes et doublons d'un run")
    ap.add_argument("ingest_ts", help="ex. 20261224T070000Z")
    ts = ap.parse_args().ingest_ts
    spark = build_spark(app_name="idempotence")
    try:
        rows = count(spark, hdfs_datalake_uri().rstrip("/"), ts)
    finally:
        spark.stop()
    print(f"IDEMPOTENCE run {ts}")
    for table, n, dup in rows:
        print(f"IDEMPOTENCE {table:<30}{n:>9} lignes" + ("" if dup is None else f"{dup:>5} doublons"))


if __name__ == "__main__":
    main()
