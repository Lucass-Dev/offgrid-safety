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
import re
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

from hdfs import InsecureClient

try:
    from ingestion.lake_paths import ENTITIES
except ImportError:  # script lancé seul depuis ingestion/
    from lake_paths import ENTITIES

log = logging.getLogger("transfer_hdfs")

DEFAULT_NAMENODE_HTTP = "http://namenode:9870"
DEFAULT_HDFS_BASE = "/datalake"
DEFAULT_HDFS_USER = "root"
TS_RE = re.compile(r"^\d{8}T\d{6}Z$")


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
    keep_run: str | None = None,
) -> dict:
    """
    Upload récursif de LOCAL_DATALAKE vers HDFS.
    Chemins HDFS = hdfs_base / relatif (ex. /datalake/raw/ign/altimetrie/<ts>/batch_000.json.gz).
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

    skipped = 0
    for path in files:
        rel = path.relative_to(root).as_posix()
        dest = f"{base}/{rel}"
        if already_there(client, path, dest):
            skipped += 1
            continue
        parent = str(Path(dest).parent)
        client.makedirs(parent)
        client.upload(dest, str(path), overwrite=True)
        uploaded.append(dest)
        log.info("uploadé hdfs://namenode:8020%s", dest)

    days = int(os.getenv("RAW_RETENTION_DAYS") or 0)
    purged = purge_old_runs(client, root, base, days, keep_run) if days > 0 else []
    log.info("bilan transfert | envoyes=%d deja_presents=%d runs_supprimes=%d", len(uploaded), skipped, len(purged))

    return {
        "namenode_http": nn,
        "hdfs_base": base,
        "skipped": skipped,
        "purged": purged,
        "uri_prefix": f"hdfs://namenode:8020{base}/",
        "n_files": len(uploaded),
        "uploaded": uploaded,
        "dry_run": False,
    }


def already_there(client, path: Path, dest: str) -> bool:
    """Même taille sur HDFS et fichier local pas modifié depuis l'envoi : inutile de le renvoyer."""
    st = client.status(dest, strict=False)
    local = path.stat()
    return bool(st) and st["length"] == local.st_size and st["modificationTime"] >= local.st_mtime * 1000


def purge_old_runs(client, root: Path, base: str, days: int, keep_run: str | None = None,
                   now: datetime | None = None) -> list[str]:
    """
    Supprime les fichiers bruts des runs de plus de `days` jours (HDFS et copie locale).
    Le run en cours (`keep_run`) et le plus récent de chaque entité sont toujours gardés : ARCEP, étoiles et éphéméride
    ne sont pas retéléchargées à chaque run. Les couches formatted et usage ne sont jamais touchées.
    """
    limit = ((now or datetime.now(timezone.utc)) - timedelta(days=days)).strftime("%Y%m%dT%H%M%SZ")
    purged = []
    for group, entity in ENTITIES.items():
        rel = f"raw/{group}/{entity}"
        local = root / rel
        on_hdfs = client.list(f"{base}/{rel}") if client.status(f"{base}/{rel}", strict=False) else []
        on_disk = [p.name for p in local.iterdir()] if local.is_dir() else []
        for names, delete in ((on_hdfs, lambda d: client.delete(f"{base}/{rel}/{d}", recursive=True)),
                              (on_disk, lambda d: shutil.rmtree(local / d))):
            runs = sorted(d for d in names if TS_RE.match(d))
            for d in runs[:-1]:
                if d < limit and d != keep_run:
                    delete(d)
                    purged.append(f"{rel}/{d}")
    return sorted(set(purged))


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
