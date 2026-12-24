"""Helpers partagés : écriture Delta formatted + résolution partition raw."""
from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timezone

from pyspark.sql import DataFrame

from ingestion.transfer_hdfs import DEFAULT_HDFS_BASE, hdfs_client
from ingestion.lake_paths import table

log = logging.getLogger("format_common")

TS_RE = re.compile(r"^\d{8}T\d{6}Z$")
LAYER_RAW = "raw"
LAYER_FMT = "formatted"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_delta(df: DataFrame, dest: str, ingest_ts: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ingest_ts = '{ingest_ts}'")
        .partitionBy("ingest_ts")
        .save(dest)
    )


def hdfs_key(uri_or_path: str) -> str:
    """hdfs://host:port/path → /path (clé WebHDFS)."""
    if uri_or_path.startswith("hdfs://"):
        parts = uri_or_path.split("/", 3)
        return f"/{parts[3]}" if len(parts) > 3 else uri_or_path
    return uri_or_path


def resolve_raw_ts(api: str, preferred_ts: str, hdfs_base: str | None = None) -> str:
    """
    Partition raw à formater.
    Préfère preferred_ts ; sinon dernière partition présente (données de référence
    réutilisées sans réécrire le dossier du run courant).
    """
    base = (hdfs_base or os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE)).rstrip("/")
    client = hdfs_client()
    preferred = f"{base}/{LAYER_RAW}/{table(api)}/{preferred_ts}"
    try:
        if client.status(preferred, strict=False):
            return preferred_ts
    except Exception:
        pass

    parent = f"{base}/{LAYER_RAW}/{table(api)}"
    try:
        dirs = [d for d in client.list(parent) if TS_RE.match(d)]
    except Exception as exc:
        raise RuntimeError(
            f"format {api} : pas de raw pour {preferred_ts} et listing {parent} impossible : {exc}"
        ) from exc
    if not dirs:
        raise RuntimeError(f"format {api} : aucune partition sous {parent}")
    chosen = sorted(dirs)[-1]
    log.warning(
        "%s : partition %s absente → formatage de la dernière disponible %s",
        api,
        preferred_ts,
        chosen,
    )
    return chosen
