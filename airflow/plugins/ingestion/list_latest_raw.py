"""
Liste les dernières données raw présentes dans le bucket S3 LocalStack.

Arborescence attendue :
    raw/<nom_api>/<timestamp_pipeline>/<fichiers>

Pour chaque API sous raw/, on prend le timestamp le plus récent (ordre lexicographique
OK avec le format %Y%m%dT%H%M%SZ) et on liste les fichiers de ce dossier.

Usage :
    python list_latest_raw.py
"""
from __future__ import annotations

import argparse
import logging
import os
from collections import defaultdict

from ingestion.transfer_s3 import DEFAULT_BUCKET, DEFAULT_ENDPOINT, s3_client

log = logging.getLogger("list_latest_raw")


def run(
    bucket: str | None = None,
    endpoint_url: str | None = None,
    raw_prefix: str = "raw/",
) -> dict:
    bucket = bucket or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    endpoint = endpoint_url or os.getenv("S3_ENDPOINT_URL", DEFAULT_ENDPOINT)
    client = s3_client(endpoint_url=endpoint)

    # raw/<api>/<timestamp>/<fichier>
    by_api: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))

    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=raw_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            parts = key.split("/")
            # raw / api / timestamp / fichier...
            if len(parts) < 4:
                continue
            _, api, ts, *rest = parts
            filename = "/".join(rest)
            if not filename or filename.endswith("/"):
                continue
            by_api[api][ts].append(key)

    latest: dict[str, dict] = {}
    for api, runs in sorted(by_api.items()):
        newest_ts = max(runs.keys())
        files = sorted(runs[newest_ts])
        latest[api] = {
            "timestamp": newest_ts,
            "prefix": f"raw/{api}/{newest_ts}/",
            "n_files": len(files),
            "files": files,
            "uris": [f"s3://{bucket}/{k}" for k in files],
        }
        log.info(
            "dernières données %s @ %s → %d fichier(s)",
            api,
            newest_ts,
            len(files),
        )
        for k in files:
            log.info("  - s3://%s/%s", bucket, k)

    if not latest:
        log.warning("aucune donnée sous s3://%s/%s", bucket, raw_prefix)

    return {
        "bucket": bucket,
        "endpoint": endpoint,
        "latest_by_api": latest,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Liste les derniers raw/* sur S3 LocalStack")
    ap.add_argument("--bucket", help="nom du bucket")
    a = ap.parse_args()
    summary = run(bucket=a.bucket)
    log.info("résumé : %s", summary)


if __name__ == "__main__":
    main()
