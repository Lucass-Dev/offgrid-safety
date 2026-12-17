"""
Création d'une SparkSession locale avec Delta Lake + HDFS.

Les jars Delta sont embarqués dans l'image (/opt/delta-jars) pour éviter
le téléchargement Ivy au runtime (truststore Java souvent cassé dans l'image Airflow).

Variables d'environnement :
    SPARK_MASTER          défaut local[*]
    SPARK_DRIVER_MEMORY   défaut 2g
    HDFS_DEFAULT_FS       défaut hdfs://namenode:8020
    HDFS_REPLICATION      défaut 2 (= nombre de datanodes)
    DELTA_JARS            chemins jars séparés par des virgules
"""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

DEFAULT_MASTER = "local[*]"
DEFAULT_DRIVER_MEMORY = "2g"
DEFAULT_FS = "hdfs://namenode:8020"
DEFAULT_DELTA_JARS = (
    "/opt/delta-jars/delta-spark_2.12-3.2.1.jar,"
    "/opt/delta-jars/delta-storage-3.2.1.jar"
)


def build_spark(app_name: str = "offgrid-safety") -> SparkSession:
    master = os.getenv("SPARK_MASTER", DEFAULT_MASTER)
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", DEFAULT_DRIVER_MEMORY)
    default_fs = os.getenv("HDFS_DEFAULT_FS", DEFAULT_FS)
    delta_jars = os.getenv("DELTA_JARS", DEFAULT_DELTA_JARS)

    for jar in delta_jars.split(","):
        path = Path(jar.strip())
        if not path.is_file():
            raise FileNotFoundError(
                f"jar Delta introuvable : {path} "
                "(rebuild l'image Airflow pour télécharger /opt/delta-jars)"
            )

    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars", delta_jars)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.defaultFS", default_fs)
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .config("spark.hadoop.dfs.permissions.enabled", "false")
        # 2 datanodes : sans ça le client Spark écrit avec dfs.replication=3 (défaut Hadoop)
        # → blocs « sous-répliqués » permanents (détecté par le monitoring pipeline-metrics)
        .config("spark.hadoop.dfs.replication", os.getenv("HDFS_REPLICATION", "2"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def hdfs_datalake_uri(hdfs_base: str | None = None) -> str:
    """Racine datalake en URI HDFS (ex. hdfs://namenode:8020/datalake)."""
    default_fs = os.getenv("HDFS_DEFAULT_FS", DEFAULT_FS).rstrip("/")
    base = (hdfs_base or os.getenv("HDFS_BASE", "/datalake")).rstrip("/")
    if not base.startswith("/"):
        base = f"/{base}"
    return f"{default_fs}{base}"
