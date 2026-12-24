"""
Ingestion éphémérides JPL DE421 (NASA) -> couche raw du data lake.

Rôle dans Beacon : « Fait-il nuit ? La Lune gêne-t-elle ? ». DE421 donne la position du Soleil,
de la Lune et de la Terre à n'importe quelle date (1900-2053). Skyfield s'en sert ensuite, pour
chaque zone blanche : coucher / lever du Soleil, nuit astronomique (Soleil < -18°), lever et phase
de la Lune, et position des étoiles Hipparcos et des satellites (hauteur / azimut).

SOURCE (sans clé) — même fichier, serveurs essayés dans l'ordre :
    1. https://ssd.jpl.nasa.gov/ftp/eph/planets/bsp/de421.bsp           (JPL Solar System Dynamics)
    2. https://naif.jpl.nasa.gov/pub/naif/generic_kernels/spk/planets/a_old_versions/de421.bsp  (NAIF, NASA)
    Format SPK (binaire NASA/NAIF « DAF »), ~16 Mo, couverture 1899-07-29 -> 2053-10-09.
    Domaine public (NASA/JPL).

ÉCRIT (fichier tel que publié, non transformé) :
    raw/jpl/ephemerides/<timestamp_pipeline>/de421.bsp
    raw/jpl/ephemerides/<timestamp_pipeline>/_manifest.json     écrit en DERNIER

DONNÉE DE RÉFÉRENCE : l'éphéméride ne change pas. Si elle est déjà ingérée (n'importe quel run précédent),
le run du jour ne refait rien (0 téléchargement) ; --force pour réingérer.
Contrôles (lecture de l'en-tête SPK, sans librairie) : format DAF/SPK, présence du Soleil (10),
de la Lune (301), de la Terre (399) et du barycentre Terre-Lune (3), couverture incluant la date du run.

STOCKAGE : S3 si S3_BUCKET est défini (S3_ENDPOINT_URL pour MinIO), sinon ./datalake (ou LOCAL_DATALAKE).

Usage :
    python jpl_de421.py --probe     # en-têtes HTTP (taille, date) de chaque serveur, ne télécharge rien
    python jpl_de421.py             # télécharge, contrôle, écrit
    python jpl_de421.py --force
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import struct
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_jpl")


# =========================================================================== logs : barre de progression + clé=valeur
BAR_WIDTH = 20


def bar(done: float, total: float, width: int = BAR_WIDTH) -> str:
    """Barre de progression texte, sans tqdm (lisible dans les logs Airflow) : [██████░░░░]  60.0 %"""
    frac = 1.0 if not total else min(max(done / total, 0.0), 1.0)
    full = int(round(frac * width))
    return f"[{'█' * full}{'░' * (width - full)}] {100 * frac:5.1f} %"


def kv(**fields) -> str:
    """Champs clé=valeur, faciles à filtrer dans les logs (grep source=anfr) ; valeurs avec espaces entre guillemets."""
    out = []
    for k, v in fields.items():
        if v is None or v == "":
            continue
        v = f"{v:.2f}".rstrip("0").rstrip(".") if isinstance(v, float) else str(v)
        out.append(f'{k}="{v}"' if " " in v else f"{k}={v}")
    return " ".join(out)


def fmt_s(seconds: float) -> str:
    s = int(seconds)
    return f"{s // 60}m{s % 60:02d}s" if s >= 60 else f"{s}s"


class _StepBar(logging.Filter):
    """Ajoute une barre aux lignes d'étape « [2/4] … » et « (3/8) … » : [2/4] [█████░░░░░]  50.0 % …"""
    RE = re.compile(r"^(\s*)([\[(])(\d+)/(\d+)([\])]) ")

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()                       # message déjà formaté (les « %d/%d » sont remplacés)
        m = self.RE.match(msg)
        if m and "█" not in msg and "░" not in msg:    # pas de double barre
            i, n = int(m.group(3)), int(m.group(4))
            record.msg, record.args = f"{m.group(0)}{bar(i, n, 10)} | " + msg[m.end():], ()
        return True


log.addFilter(_StepBar())


class Progress:
    """Progression sans tqdm, au plus toutes les `every_s` secondes :
    <libellé> [████████░░░░░░░░░░░░]  40.0 % | source=anfr fait=200000 total=518332 unite=lignes debit=3980/s ecoule=51s reste=1m07s
    """

    def __init__(self, label: str, total: float, unit: str, every_s: float = 5.0) -> None:
        self.label, self.total, self.unit, self.every_s = label, max(total, 1), unit, every_s
        self.t0 = self.last = time.monotonic()
        self.done = 0.0

    @staticmethod
    def fmt(seconds: float) -> str:
        return fmt_s(seconds)

    _fmt = fmt

    def update(self, n: float = 1, extra: str = "", force: bool = False) -> None:
        self.done += n
        now = time.monotonic()
        if not force and now - self.last < self.every_s and self.done < self.total:
            return
        self.last = now
        elapsed = now - self.t0
        rate = self.done / elapsed if elapsed > 0 else 0.0
        eta = (self.total - self.done) / rate if rate > 0 else 0.0
        log.info("%s %s | %s", self.label, bar(self.done, self.total),
                 kv(source=API, fait=int(self.done), total=int(self.total), unite=self.unit,
                    debit=f"{rate:.0f}/s", ecoule=fmt_s(elapsed), reste=fmt_s(eta), info=extra))

# =========================================================================== configuration
FILENAME = "de421.bsp"
SOURCES = [
    f"https://ssd.jpl.nasa.gov/ftp/eph/planets/bsp/{FILENAME}",
    f"https://naif.jpl.nasa.gov/pub/naif/generic_kernels/spk/planets/a_old_versions/{FILENAME}",
]
MIN_SIZE = 15 * 1024 * 1024        # DE421 fait ~16 Mo ; en dessous = page d'erreur ou fichier tronqué
REQUIRED_BODIES = {10: "Soleil", 301: "Lune", 399: "Terre", 3: "barycentre Terre-Lune"}
J2000 = datetime(2000, 1, 1, 12, tzinfo=timezone.utc)      # origine du temps des fichiers SPK (TDB ≈ UTC ici)
CHUNK = 256 * 1024
TIMEOUT_S = (10, 120)
MAX_RETRIES = 2
LAYER, API, ENTITY = "raw", "jpl", "ephemerides"
TS_RE = re.compile(r"^\d{8}T\d{6}Z$")      # convention de l'équipe : raw/<api>/<entité>/<timestamp>/
UA = {"User-Agent": "offgrid-safety-datalake (ISEP student project)"}

def pipeline_timestamp(pipeline_ts: str | None = None) -> str:
    """Dossier du run : timestamp de déclenchement fourni par Airflow (ex. 20261216T053000Z), sinon maintenant."""
    ts = pipeline_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if not TS_RE.match(ts):
        raise ValueError(f"pipeline_ts invalide {ts!r} (attendu AAAAMMJJTHHMMSSZ)")
    return ts



# =========================================================================== stockage
class Storage:
    """S3 (ou MinIO via S3_ENDPOINT_URL) si S3_BUCKET est défini, sinon dossier local."""

    def __init__(self) -> None:
        self.bucket = os.getenv("S3_BUCKET")
        if self.bucket:
            import boto3
            self.s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "eu-west-3"),
                                   endpoint_url=os.getenv("S3_ENDPOINT_URL") or None)
        else:
            self.root = Path(os.getenv("LOCAL_DATALAKE", "datalake"))

    def exists(self, key: str) -> bool:
        if not self.bucket:
            return (self.root / key).exists()
        from botocore.exceptions import ClientError
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def get_json(self, key: str):
        if self.bucket:
            return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())
        return json.loads((self.root / key).read_bytes())

    def put_bytes(self, key: str, body: bytes, content_type: str) -> int:
        if self.bucket:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType=content_type)
        else:
            p = self.root / key
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(p.suffix + ".tmp")
            tmp.write_bytes(body)
            tmp.replace(p)                     # écriture atomique
        return len(body)

    def put_json(self, key: str, obj) -> int:
        return self.put_bytes(key, json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8"),
                              "application/json")

    def list_dirs(self, prefix: str) -> list[str]:
        if not self.bucket:
            d = self.root / prefix
            return sorted(p.name for p in d.iterdir() if p.is_dir()) if d.exists() else []
        out = []
        for page in self.s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix + "/", Delimiter="/"):
            out += [c["Prefix"].rstrip("/").rsplit("/", 1)[-1] for c in page.get("CommonPrefixes", [])]
        return sorted(out)

    def delete_prefix(self, prefix: str) -> None:
        if not self.bucket:
            shutil.rmtree(self.root / prefix, ignore_errors=True)
            return
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix + "/"):
            objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
            if objs:
                self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": objs})

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}" if self.bucket else str(self.root / key)


# =========================================================================== téléchargement
def _short(e: Exception) -> str:
    msg = str(e)
    for key in ("timed out", "Failed to resolve", "Name or service not known", "Connection refused",
                "Connection reset", "SSL"):
        if key in msg:
            return f"{type(e).__name__} ({key})"
    return f"{type(e).__name__} ({msg[:100]})"


def download(url: str) -> bytes:
    """Téléchargement en flux avec progression toutes les 2 s ; ConnectionError -> serveur suivant."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with requests.get(url, headers=UA, timeout=TIMEOUT_S, stream=True) as r:
                if r.status_code != 200:
                    log.warning("    HTTP %s : serveur suivant", r.status_code)
                    raise ConnectionError(f"{url} : HTTP {r.status_code}")
                total = int(r.headers.get("Content-Length") or 0)
                chunks, got, t0, last = [], 0, time.monotonic(), time.monotonic()
                for chunk in r.iter_content(CHUNK):
                    chunks.append(chunk)
                    got += len(chunk)
                    now = time.monotonic()
                    if now - last >= 2:
                        last = now
                        rate = got / max(now - t0, 1e-6)
                        log.info("    %s %s | %s", FILENAME, bar(got, total or got),
                                 kv(source=API, mo=f"{got / 1e6:.1f}/{total / 1e6:.1f}", debit=f"{rate / 1e6:.1f}Mo/s",
                                    reste=fmt_s((total - got) / rate) if total else None))
                if total and got != total:
                    raise IOError(f"reçu {got} octets sur {total} annoncés")
                log.info("    téléchargé : %.1f Mo en %.1f s", got / 1e6, time.monotonic() - t0)
                return b"".join(chunks)
        except requests.ConnectTimeout as e:
            log.warning("    %s : serveur suivant", _short(e))
            raise ConnectionError(f"{url} : {_short(e)}")
        except (requests.RequestException, IOError) as e:
            err = _short(e) if isinstance(e, requests.RequestException) else str(e)
            if attempt == MAX_RETRIES:
                raise ConnectionError(f"{url} : {err}")
            log.warning("    tentative %d/%d échouée : %s, nouvel essai dans 5 s", attempt, MAX_RETRIES, err)
            time.sleep(5)
    raise AssertionError


def fetch() -> tuple[bytes, str]:
    tried = []
    for url in SOURCES:
        log.info("    serveur : %s", url)
        try:
            return download(url), url
        except ConnectionError as e:
            tried.append(str(e))
    raise RuntimeError("aucun serveur JPL/NAIF joignable :\n  " + "\n  ".join(tried))


# =========================================================================== lecture de l'en-tête SPK (DAF)
def read_spk_segments(data: bytes) -> list[dict]:
    """Lit les résumés de segments d'un fichier SPK (format NAIF DAF) sans librairie externe.

    Enregistrement 1 (1024 octets) : 'DAF/SPK ', ND, NI, ..., FWARD (1er enregistrement de résumés),
    format binaire ('LTL-IEEE' ou 'BIG-IEEE'). Chaque enregistrement de résumés : NEXT, PREV, NSUM
    puis NSUM résumés de ND doubles (début/fin en secondes TDB depuis J2000) + NI entiers
    (cible, centre, repère, type, adresse début, adresse fin).
    """
    if len(data) < 2048 or data[:8] != b"DAF/SPK ":
        raise ValueError(f"pas un fichier SPK (en-tête {data[:8]!r})")
    fmt = data[88:96]
    end = "<" if fmt == b"LTL-IEEE" else ">" if fmt == b"BIG-IEEE" else None
    if end is None:
        raise ValueError(f"format binaire inconnu {fmt!r}")
    nd, ni = struct.unpack(f"{end}ii", data[8:16])
    fward = struct.unpack(f"{end}i", data[76:80])[0]
    ss = nd + (ni + 1) // 2                                # taille d'un résumé (en doubles)
    segments, rec, seen = [], fward, set()
    while rec and rec not in seen:
        seen.add(rec)
        off = (rec - 1) * 1024
        nxt, _prev, nsum = struct.unpack(f"{end}3d", data[off:off + 24])
        for k in range(int(nsum)):
            s = off + 24 + k * ss * 8
            dbl = struct.unpack(f"{end}{nd}d", data[s:s + nd * 8])
            ints = struct.unpack(f"{end}{ni}i", data[s + nd * 8:s + nd * 8 + ni * 4])
            segments.append({"target": ints[0], "center": ints[1], "frame": ints[2], "type": ints[3],
                             "start": J2000 + timedelta(seconds=dbl[0]),
                             "end": J2000 + timedelta(seconds=dbl[1])})
        rec = int(nxt)
    if not segments:
        raise ValueError("aucun segment trouvé dans le fichier SPK")
    return segments


def check(data: bytes, run_date: date) -> dict:
    if len(data) < MIN_SIZE:
        raise ValueError(f"fichier trop petit ({len(data)} octets) : page d'erreur ou téléchargement tronqué")
    segs = read_spk_segments(data)
    targets = {s["target"] for s in segs}
    missing = [n for t, n in REQUIRED_BODIES.items() if t not in targets]
    if missing:
        raise ValueError(f"corps absents de l'éphéméride : {missing}")
    start = max(s["start"] for s in segs if s["target"] in REQUIRED_BODIES)
    end = min(s["end"] for s in segs if s["target"] in REQUIRED_BODIES)
    rd = datetime(run_date.year, run_date.month, run_date.day, tzinfo=timezone.utc)
    if not start <= rd <= end:
        raise ValueError(f"la date {run_date} est hors couverture ({start:%Y-%m-%d} -> {end:%Y-%m-%d})")
    return {
        "bytes": len(data), "segments": len(segs), "bodies": sorted(targets),
        "coverage_start": start.date().isoformat(), "coverage_end": end.date().isoformat(),
        "years_left": round((end - rd).days / 365.25, 1),
    }


# =========================================================================== run
def existing_reference(store: Storage) -> str | None:
    base = f"{LAYER}/{API}/{ENTITY}"
    for d in reversed(store.list_dirs(base)):
        key = f"{base}/{d}/_manifest.json"
        if store.exists(key) and store.exists(f"{base}/{d}/{FILENAME}"):
            return key
    return None


def run(run_date: date | None = None, force: bool = False, pipeline_ts: str | None = None) -> str:
    """Point d'entrée (CLI et tâche Airflow). Retourne l'emplacement du manifeste."""
    t0 = time.monotonic()
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"

    log.info("[1/4] éphéméride %s (Soleil, Lune, Terre)", FILENAME)
    if force:
        store.delete_prefix(prefix)
    else:
        ref = existing_reference(store)
        if ref:
            log.info("    référence déjà ingérée (%s) : l'éphéméride ne change pas, rien à faire", store.uri(ref))
            return store.uri(ref)

    log.info("[2/4] téléchargement")
    data, url = fetch()

    log.info("[3/4] contrôles qualité (format SPK, corps présents, couverture)")
    quality = check(data, run_date)
    log.info("    OK : %d segments | corps %s | couverture %s -> %s (encore %.0f ans)",
             quality["segments"], quality["bodies"], quality["coverage_start"], quality["coverage_end"],
             quality["years_left"])

    key = f"{prefix}/{FILENAME}"
    log.info("[4/4] écriture -> %s", store.uri(key))
    store.put_bytes(key, data, "application/octet-stream")
    store.put_json(manifest_key, {
        "source": "jpl-de421", "run_date": run_date.isoformat(), "pipeline_ts": ts, "url": url,
        "files": [key], "md5": hashlib.md5(data).hexdigest(), "sha256": hashlib.sha256(data).hexdigest(),
        "quality": quality,
        "usage": "Skyfield : load('de421.bsp') -> Soleil/Lune (nuit, crépuscules, phase lunaire), "
                 "positions des étoiles et satellites",
        "attribution": "JPL Planetary and Lunar Ephemeris DE421 — NASA/JPL (domaine public)",
        "duration_s": round(time.monotonic() - t0, 1),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %.1f s | %.1f Mo | %s", time.monotonic() - t0, len(data) / 1e6, store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, mo=round(len(data) / 1e6, 1), segments=quality["segments"],
                                             couverture=f"{quality['coverage_start']}..{quality['coverage_end']}",
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def probe() -> None:
    """En-têtes HTTP de chaque serveur (taille, date de modification) : ne télécharge rien."""
    for url in SOURCES:
        try:
            r = requests.head(url, headers=UA, timeout=TIMEOUT_S, allow_redirects=True)
            log.info("%s -> HTTP %s | %.1f Mo | modifié %s", url, r.status_code,
                     int(r.headers.get("Content-Length") or 0) / 1e6, r.headers.get("Last-Modified", "?"))
        except requests.RequestException as e:
            log.info("%s -> injoignable : %s", url, _short(e))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion JPL DE421 -> raw/jpl/ephemerides_de421/")
    ap.add_argument("--probe", action="store_true", help="vérifie les serveurs, ne télécharge rien")
    ap.add_argument("--date", type=date.fromisoformat)
    ap.add_argument("--force", action="store_true", help="réingérer même si la référence existe")
    a = ap.parse_args()
    if a.probe:
        probe()
        return
    run(a.date, a.force)


if __name__ == "__main__":
    main()
