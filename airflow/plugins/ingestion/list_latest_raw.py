"""
Liste les dernières données raw présentes sur HDFS.

Arborescence attendue :
    /datalake/raw/<nom_api>/<entité>/<timestamp_pipeline>/<fichiers>

Pour chaque API sous raw/, on prend le timestamp le plus récent
(format %Y%m%dT%H%M%SZ) et on liste les fichiers de ce dossier.

Usage :
    python list_latest_raw.py
"""
from __future__ import annotations

import argparse
import logging
import os
from collections import defaultdict

from ingestion.transfer_hdfs import (
    DEFAULT_HDFS_BASE,
    DEFAULT_NAMENODE_HTTP,
    hdfs_client,
)

log = logging.getLogger("list_latest_raw")


def run(
    hdfs_base: str | None = None,
    namenode_http: str | None = None,
    raw_subdir: str = "raw",
) -> dict:
    base = (hdfs_base or os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE)).rstrip("/")
    nn = namenode_http or os.getenv("HDFS_NAMENODE_HTTP", DEFAULT_NAMENODE_HTTP)
    client = hdfs_client(namenode_http=nn)

    raw_root = f"{base}/{raw_subdir}"
    # raw/<api>/<entité>/<timestamp>/<fichier>
    by_api: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))

    try:
        apis = client.list(raw_root)
    except Exception as exc:  # dossier absent au premier run
        log.warning("impossible de lister %s : %s", raw_root, exc)
        return {
            "namenode_http": nn,
            "hdfs_base": base,
            "latest_by_api": {},
        }

    apis = [f"{group}/{entity}" for group in apis for entity in client.list(f"{raw_root}/{group}")]
    for api in apis:
        api_path = f"{raw_root}/{api}"
        try:
            timestamps = client.list(api_path)
        except Exception:
            continue
        for ts in timestamps:
            ts_path = f"{api_path}/{ts}"
            try:
                files = client.list(ts_path)
            except Exception:
                continue
            for name in files:
                key = f"{raw_subdir}/{api}/{ts}/{name}"
                by_api[api][ts].append(key)

    latest: dict[str, dict] = {}
    for api, runs in sorted(by_api.items()):
        newest_ts = max(runs.keys())
        files = sorted(runs[newest_ts])
        latest[api] = {
            "timestamp": newest_ts,
            "prefix": f"{raw_subdir}/{api}/{newest_ts}/",
            "n_files": len(files),
            "files": files,
            "uris": [f"hdfs://namenode:8020{base}/{k}" for k in files],
        }
        log.info(
            "dernières données %s @ %s → %d fichier(s)",
            api,
            newest_ts,
            len(files),
        )
        for k in files:
            log.info("  - hdfs://namenode:8020%s/%s", base, k)

    if not latest:
        log.warning("aucune donnée sous %s/%s", base, raw_subdir)

    return {
        "namenode_http": nn,
        "hdfs_base": base,
        "latest_by_api": latest,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Liste les derniers raw/* sur HDFS")
    ap.add_argument("--hdfs-base", help="racine HDFS")
    a = ap.parse_args()
    summary = run(hdfs_base=a.hdfs_base)
    log.info("résumé : %s", summary)


if __name__ == "__main__":
    main()
