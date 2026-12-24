"""
Ingestion CelesTrak — orbites des satellites de messagerie d'urgence -> couche raw du data lake.

Rôle dans Beacon : « Quand un satellite d'urgence passe-t-il au-dessus de moi ? ». Les orbites du jour
(éléments GP / OMM) permettent à Skyfield de calculer, pour chaque zone blanche, les prochains
passages (heure, hauteur, azimut), en tenant compte du relief IGN qui masque l'horizon.

CONSTELLATIONS (qui sert quels téléphones / balises) :
    globalstar    Globalstar         iPhone 14+ (« Urgence SOS par satellite »)             orbite basse
    iridium-NEXT  Iridium NEXT       Garmin inReach, Zoleo, balises SOS                     orbite basse
    INMARSAT      Inmarsat (GEO)     réseau Skylo : Pixel 9+, Samsung Galaxy S25+ (Android)  géostationnaire
    ALPHASAT      Alphasat (GEO)     réseau Skylo (bande L, Europe)                         géostationnaire

SOURCE (sans clé) : https://celestrak.org/NORAD/elements/gp.php?GROUP=<groupe>&FORMAT=json
                    (ou NAME=<nom> pour les satellites GEO) — format OMM JSON (standard CCSDS).
    Règles CelesTrak : les données sont mises à jour toutes les ~2 h ; ne pas télécharger le même
    groupe plus d'une fois toutes les 2 h. Un 403 = adresse bloquée pour abus -> on N'INSISTE PAS.

ÉCRIT (réponses brutes) :
    raw/celestrak/orbites/<timestamp_pipeline>/<groupe>.json
    raw/celestrak/orbites/<timestamp_pipeline>/_manifest.json       écrit en DERNIER

GARANTIES : 1 requête par groupe et par run ; si le run précédent date de moins de 2 h, rien n'est
retéléchargé (règle CelesTrak) ; reprise groupe par groupe ; pas de
nouvel essai sur 403/404 ; contrôles : champs OMM présents, identifiants uniques, type d'orbite
cohérent (révolutions/jour), fraîcheur des orbites (âge de l'époque).

STOCKAGE : S3 si S3_BUCKET est défini (S3_ENDPOINT_URL pour MinIO), sinon ./datalake (ou LOCAL_DATALAKE).

Usage :
    python celestrak_gp.py --probe       # 1 requête (globalstar) : nombre de satellites, exemple, n'écrit rien
    python celestrak_gp.py               # les 4 groupes
    python celestrak_gp.py --force       # réingérer aujourd'hui (attention à la règle des 2 h)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import statistics
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_celestrak")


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
BASE_URL = "https://celestrak.org/NORAD/elements/gp.php"
# nom -> (paramètre de requête, valeur, système, orbite attendue, nb minimum de satellites)
GROUPS = {
    "globalstar": ("GROUP", "globalstar", "Globalstar — iPhone SOS satellite", "LEO", 20),
    "iridium-NEXT": ("GROUP", "iridium-NEXT", "Iridium NEXT — Garmin inReach / balises", "LEO", 60),
    "inmarsat": ("NAME", "INMARSAT", "Inmarsat — réseau Skylo (Android)", "GEO", 3),
    "alphasat": ("NAME", "ALPHASAT", "Alphasat — réseau Skylo (Android, Europe)", "GEO", 1),
}
REQUIRED_FIELDS = ["OBJECT_NAME", "OBJECT_ID", "NORAD_CAT_ID", "EPOCH", "MEAN_MOTION", "ECCENTRICITY",
                   "INCLINATION", "RA_OF_ASC_NODE", "ARG_OF_PERICENTER", "MEAN_ANOMALY", "BSTAR"]
# révolutions par jour : LEO Iridium ~14,3 / Globalstar ~12,6 ; GEO ~1,0
MEAN_MOTION_RANGE = {"LEO": (11.0, 16.5), "GEO": (0.9, 1.1)}
MAX_MEDIAN_AGE_DAYS = 7          # orbites plus vieilles = prévisions de passage fausses
PAUSE_BETWEEN_S = 2              # politesse entre deux groupes
TIMEOUT_S = (10, 60)
MAX_RETRIES = 3                  # seulement sur réseau / 5xx ; jamais sur 403 / 404
LAYER, API, ENTITY = "raw", "celestrak", "orbites"
MIN_INTERVAL_S = 2 * 3600       # règle CelesTrak : pas plus d'un téléchargement par groupe toutes les 2 h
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

    def get_bytes(self, key: str) -> bytes:
        if self.bucket:
            return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return (self.root / key).read_bytes()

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
        """Sous-dossiers directs de `prefix` (ici : les timestamps des runs précédents)."""
        if not self.bucket:
            d = self.root / prefix
            return sorted(p.name for p in d.iterdir() if p.is_dir()) if d.exists() else []
        out = []
        for page in self.s3.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix + "/", Delimiter="/"):
            out += [c["Prefix"].rstrip("/").rsplit("/", 1)[-1] for c in page.get("CommonPrefixes", [])]
        return sorted(out)

    def get_json(self, key: str):
        return json.loads(self.get_bytes(key))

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


# =========================================================================== API
def fetch(session: requests.Session, name: str) -> tuple[bytes, str]:
    """1 requête pour un groupe. Nouvel essai seulement sur réseau / 5xx (jamais sur 403 / 404)."""
    param, value = GROUPS[name][:2]
    params = {param: value, "FORMAT": "json"}
    url = requests.Request("GET", BASE_URL, params=params).prepare().url
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(BASE_URL, params=params, timeout=TIMEOUT_S)
        except requests.RequestException as e:
            err = f"réseau : {type(e).__name__}"
        else:
            if r.status_code == 200:
                return r.content, url
            if r.status_code == 403:
                raise RuntimeError(f"CelesTrak 403 : adresse bloquée (trop de requêtes ?). Ne pas relancer "
                                   f"avant 2 h. {r.text[:200]}")
            if r.status_code == 404:
                raise RuntimeError(f"CelesTrak 404 pour {url} : groupe ou nom inconnu")
            if r.status_code < 500:
                raise RuntimeError(f"CelesTrak HTTP {r.status_code} : {r.text[:200]}")
            err = f"HTTP {r.status_code}"
        if attempt == MAX_RETRIES:
            raise RuntimeError(f"CelesTrak injoignable après {MAX_RETRIES} tentatives ({err})")
        log.warning("    tentative %d/%d échouée (%s), nouvel essai dans %d s", attempt, MAX_RETRIES, err, 10 * attempt)
        time.sleep(10 * attempt)
    raise AssertionError


def parse(body: bytes, name: str) -> list[dict]:
    """La réponse doit être une liste JSON ; sinon CelesTrak a renvoyé un message texte."""
    text = body.decode("utf-8", "replace").strip()
    if not text.startswith("["):
        raise RuntimeError(f"{name} : réponse inattendue de CelesTrak : {text[:200]!r}")
    return json.loads(text)


# =========================================================================== contrôles
def _epoch(s: str) -> datetime:
    return datetime.fromisoformat(s[:26]).replace(tzinfo=timezone.utc)


def check(sats: list[dict], name: str, now: datetime) -> dict:
    _, _, system, orbit, min_n = GROUPS[name]
    if len(sats) < min_n:
        raise ValueError(f"{name} : {len(sats)} satellites (au moins {min_n} attendus)")
    missing = sorted({f for s in sats for f in REQUIRED_FIELDS if s.get(f) in (None, "")})
    if missing:
        raise ValueError(f"{name} : champs OMM manquants {missing}")
    ids = [s["NORAD_CAT_ID"] for s in sats]
    if len(set(ids)) != len(ids):
        raise ValueError(f"{name} : identifiants NORAD en double")
    lo, hi = MEAN_MOTION_RANGE[orbit]
    off = [s["OBJECT_NAME"] for s in sats if not lo <= float(s["MEAN_MOTION"]) <= hi]
    if len(off) > len(sats) // 4:                      # quelques satellites hors service / en dérive : toléré
        raise ValueError(f"{name} : {len(off)} satellites hors orbite {orbit} attendue (ex. {off[:3]})")
    ages = sorted((now - _epoch(s["EPOCH"])).total_seconds() / 86400 for s in sats)
    median_age = statistics.median(ages)
    if median_age > MAX_MEDIAN_AGE_DAYS:
        raise ValueError(f"{name} : orbites trop anciennes (âge médian {median_age:.1f} j)")
    return {
        "system": system, "orbit": orbit, "satellites": len(sats),
        "off_orbit": len(off), "epoch_age_days": {"median": round(median_age, 2), "max": round(ages[-1], 2)},
        "mean_motion": {"min": round(min(float(s["MEAN_MOTION"]) for s in sats), 4),
                        "max": round(max(float(s["MEAN_MOTION"]) for s in sats), 4)},
    }


# =========================================================================== run
def recent_ingestion(store: Storage, now: datetime, ts: str) -> str | None:
    """Manifeste d'un run précédent terminé il y a moins de 2 h (règle anti-abus de CelesTrak)."""
    base = f"{LAYER}/{API}/{ENTITY}"
    for d in reversed(store.list_dirs(base)):
        key = f"{base}/{d}/_manifest.json"
        if d != ts and TS_RE.match(d) and store.exists(key):
            done = datetime.fromisoformat(store.get_json(key)["completed_at"])
            return key if (now - done).total_seconds() < MIN_INTERVAL_S else None
    return None


def run(run_date: date | None = None, groups: list[str] | None = None, force: bool = False,
        pipeline_ts: str | None = None) -> str:
    """Point d'entrée (CLI et tâche Airflow). Retourne l'emplacement du manifeste."""
    t0 = time.monotonic()
    now = datetime.now(timezone.utc)
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    groups = groups or list(GROUPS)
    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"

    log.info("[1/3] %s | %d groupes : %s", run_date, len(groups), ", ".join(groups))
    if force:
        store.delete_prefix(prefix)
    elif store.exists(manifest_key):
        log.info("    déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
        return store.uri(manifest_key)
    else:
        recent = recent_ingestion(store, now, ts)
        if recent:
            log.info("    orbites déjà téléchargées il y a moins de 2 h (%s) : règle CelesTrak, rien à faire",
                     store.uri(recent))
            return store.uri(recent)

    log.info("[2/3] téléchargement + contrôles (1 requête par groupe)")
    files, quality, reused, written = [], {}, 0, 0
    with requests.Session() as session:
        session.headers.update(UA)
        for i, name in enumerate(groups, 1):
            key = f"{prefix}/{name}.json"
            if store.exists(key):                      # reprise : groupe déjà écrit aujourd'hui
                body, url, reused = store.get_bytes(key), "(repris)", reused + 1
                log.info("    (%d/%d) %-13s déjà présent, repris", i, len(groups), name)
            else:
                if i > 1:
                    time.sleep(PAUSE_BETWEEN_S)
                body, url = fetch(session, name)
            sats = parse(body, name)
            q = check(sats, name, now)
            if url != "(repris)":
                written += store.put_bytes(key, body, "application/json")
                log.info("    (%d/%d) %-13s %3d satellites %s | orbites âgées de %.1f j (médiane) | %d Ko",
                         i, len(groups), name, q["satellites"], q["orbit"], q["epoch_age_days"]["median"],
                         len(body) // 1024)
            files.append(key)
            quality[name] = {**q, "url": url}

    log.info("[3/3] écriture du manifeste")
    store.put_json(manifest_key, {
        "source": "celestrak-gp", "run_date": run_date.isoformat(), "pipeline_ts": ts, "format": "OMM JSON (CCSDS)",
        "endpoint": BASE_URL, "files": files, "groups_reused": reused, "bytes_written": written,
        "quality": quality, "total_satellites": sum(q["satellites"] for q in quality.values()),
        "usage": "Skyfield : EarthSatellite.from_omm(ts, fields) -> passages au-dessus de chaque zone blanche",
        "attribution": "Orbital data: CelesTrak (celestrak.org), from US Space Force / space-track.org",
        "duration_s": round(time.monotonic() - t0, 1),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %.1f s | %d satellites (%s) | %s", time.monotonic() - t0,
             sum(q["satellites"] for q in quality.values()),
             ", ".join(f"{n} {q['satellites']}" for n, q in quality.items()), store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, satellites=sum(q["satellites"] for q in quality.values()),
                                             **{n.replace("-", "_"): q["satellites"] for n, q in quality.items()},
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def probe() -> None:
    """1 requête (globalstar) : vérifie l'API et le format, n'écrit rien."""
    with requests.Session() as session:
        session.headers.update(UA)
        body, url = fetch(session, "globalstar")
        sats = parse(body, "globalstar")
        q = check(sats, "globalstar", datetime.now(timezone.utc))
        log.info("%s -> %d satellites | âge médian des orbites %.1f j", url, q["satellites"],
                 q["epoch_age_days"]["median"])
        log.info("exemple : %s", {k: sats[0].get(k) for k in REQUIRED_FIELDS})


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion CelesTrak (satellites d'urgence) -> raw/celestrak/orbites/")
    ap.add_argument("--probe", action="store_true", help="1 requête de test, n'écrit rien")
    ap.add_argument("--groups", nargs="+", choices=list(GROUPS), help="défaut : tous")
    ap.add_argument("--date", type=date.fromisoformat, help="partition (les orbites sont toujours les actuelles)")
    ap.add_argument("--force", action="store_true", help="réingérer (respecter 2 h entre deux téléchargements)")
    a = ap.parse_args()
    if a.probe:
        probe()
        return
    run(a.date, a.groups, a.force)


if __name__ == "__main__":
    main()
