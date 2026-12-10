"""
Transfert du datalake local vers le bucket S3 LocalStack.

Adresse (réseau Docker Compose) :
    endpoint : http://s3:4566
    bucket   : cfn-quickstart-bucket   (créé par S3/deploy-cfn.sh)
    URI      : s3://cfn-quickstart-bucket/<clé relative au datalake>

Depuis le Mac (hors conteneur) : http://localhost:4566

Usage :
    python transfer_s3.py
    python transfer_s3.py --dry-run
"""
from __future__ import annotations

import argparse
import logging
import mimetypes
import os
from pathlib import Path

import boto3
from botocore.client import Config

log = logging.getLogger("transfer_s3")

DEFAULT_ENDPOINT = "http://s3:4566"
DEFAULT_BUCKET = "cfn-quickstart-bucket"
DEFAULT_REGION = "eu-west-3"


def s3_client(
    endpoint_url: str | None = None,
    region_name: str | None = None,
):
    """Client S3 pointant vers LocalStack (path-style obligatoire en local)."""
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url or os.getenv("S3_ENDPOINT_URL", DEFAULT_ENDPOINT),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        region_name=region_name or os.getenv("AWS_DEFAULT_REGION", DEFAULT_REGION),
        config=Config(s3={"addressing_style": "path"}),
    )


def content_type_for(path: Path) -> str:
    if path.suffix == ".gz":
        return "application/gzip"
    guessed, _ = mimetypes.guess_type(str(path))
    return guessed or "application/octet-stream"


def run(
    local_root: str | Path | None = None,
    bucket: str | None = None,
    endpoint_url: str | None = None,
    dry_run: bool = False,
) -> dict:
    """
    Upload récursif de LOCAL_DATALAKE vers le bucket.
    Les clés S3 = chemins relatifs (ex. raw/ign/<timestamp>/batch_000.json.gz).
    """
    root = Path(local_root or os.getenv("LOCAL_DATALAKE", "datalake"))
    bucket = bucket or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    endpoint = endpoint_url or os.getenv("S3_ENDPOINT_URL", DEFAULT_ENDPOINT)

    if not root.is_dir():
        raise FileNotFoundError(f"datalake introuvable : {root}")

    files = sorted(p for p in root.rglob("*") if p.is_file())
    log.info(
        "transfert %d fichier(s) | %s → s3://%s/ (endpoint=%s)",
        len(files),
        root,
        bucket,
        endpoint,
    )

    uploaded: list[str] = []
    if dry_run:
        for path in files:
            key = path.relative_to(root).as_posix()
            log.info("dry-run : %s", key)
            uploaded.append(key)
        return {"bucket": bucket, "endpoint": endpoint, "uploaded": uploaded, "dry_run": True}

    client = s3_client(endpoint_url=endpoint)
    for path in files:
        key = path.relative_to(root).as_posix()
        extra = {"ContentEncoding": "gzip"} if path.suffix == ".gz" else {}
        client.upload_file(
            str(path),
            bucket,
            key,
            ExtraArgs={"ContentType": content_type_for(path), **extra},
        )
        uploaded.append(key)
        log.info("uploadé s3://%s/%s", bucket, key)

    return {
        "bucket": bucket,
        "endpoint": endpoint,
        "uri_prefix": f"s3://{bucket}/",
        "n_files": len(uploaded),
        "uploaded": uploaded,
        "dry_run": False,
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Transfert datalake local → S3 LocalStack")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--root", help="racine datalake (défaut LOCAL_DATALAKE)")
    ap.add_argument("--bucket", help="nom du bucket (défaut S3_BUCKET / cfn-quickstart-bucket)")
    a = ap.parse_args()
    summary = run(local_root=a.root, bucket=a.bucket, dry_run=a.dry_run)
    log.info("terminé : %s", summary)


if __name__ == "__main__":
    main()
