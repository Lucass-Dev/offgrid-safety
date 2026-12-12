"""
Transfert du datalake local vers HDFS (cluster apache/hadoop).

Adresse (réseau Docker Compose) :
    WebHDFS : http://namenode:9870
    base    : /datalake
    URI     : hdfs://namenode:8020/datalake/raw/...

UI NameNode (Mac) : http://localhost:9870

Usage :
    python transfer_hdfs.py
    python transfer_hdfs.py --dry-run
"""
from __future__ import annotations

import argparse
import logging
import os
from pathlib import Path

from hdfs import InsecureClient

log = logging.getLogger("transfer_hdfs")

DEFAULT_NAMENODE_HTTP = "http://namenode:9870"
DEFAULT_HDFS_BASE = "/datalake"
DEFAULT_HDFS_USER = "root"


def hdfs_client(
    namenode_http: str | None = None,
    user: str | None = None,
) -> InsecureClient:
    return InsecureClient(
        url=namenode_http or os.getenv("HDFS_NAMENODE_HTTP", DEFAULT_NAMENODE_HTTP),
        user=user or os.getenv("HDFS_USER", DEFAULT_HDFS_USER),
    )


def run(
    local_root: str | Path | None = None,
    hdfs_base: str | None = None,
    namenode_http: str | None = None,
    dry_run: bool = False,
) -> dict:
    """
    Upload récursif de LOCAL_DATALAKE vers HDFS.
    Chemins HDFS = hdfs_base / relatif (ex. /datalake/raw/ign/<ts>/batch_000.json.gz).
    """
    root = Path(local_root or os.getenv("LOCAL_DATALAKE", "datalake"))
    base = (hdfs_base or os.getenv("HDFS_BASE", DEFAULT_HDFS_BASE)).rstrip("/")
    nn = namenode_http or os.getenv("HDFS_NAMENODE_HTTP", DEFAULT_NAMENODE_HTTP)

    if not root.is_dir():
        raise FileNotFoundError(f"datalake introuvable : {root}")

    files = sorted(p for p in root.rglob("*") if p.is_file())
    log.info(
        "transfert %d fichier(s) | %s → %s%s/ (webhdfs=%s)",
        len(files),
        root,
        "hdfs://namenode:8020",
        base,
        nn,
    )

    uploaded: list[str] = []
    if dry_run:
        for path in files:
            rel = path.relative_to(root).as_posix()
            dest = f"{base}/{rel}"
            log.info("dry-run : %s", dest)
            uploaded.append(dest)
        return {
            "namenode_http": nn,
            "hdfs_base": base,
            "uploaded": uploaded,
            "dry_run": True,
        }

    client = hdfs_client(namenode_http=nn)
    client.makedirs(base)

    for path in files:
        rel = path.relative_to(root).as_posix()
        dest = f"{base}/{rel}"
        parent = str(Path(dest).parent)
        client.makedirs(parent)
        client.upload(dest, str(path), overwrite=True)
        uploaded.append(dest)
        log.info("uploadé hdfs://namenode:8020%s", dest)

    return {
        "namenode_http": nn,
        "hdfs_base": base,
        "uri_prefix": f"hdfs://namenode:8020{base}/",
        "n_files": len(uploaded),
        "uploaded": uploaded,
        "dry_run": False,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Transfert datalake local → HDFS")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--root", help="racine datalake (défaut LOCAL_DATALAKE)")
    ap.add_argument("--hdfs-base", help="racine HDFS (défaut HDFS_BASE / /datalake)")
    a = ap.parse_args()
    summary = run(local_root=a.root, hdfs_base=a.hdfs_base, dry_run=a.dry_run)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
