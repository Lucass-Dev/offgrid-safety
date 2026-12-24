"""
Ingestion Vigilance Météo-France (métropole) -> couche raw du data lake.

Écrit :
    raw/vigilance/cartes/<timestamp_pipeline>/carte.json      produit "carte" (CDP_CARTE_EXTERNE)
    raw/vigilance/cartes/<timestamp_pipeline>/textes.json     produit "textes" (optionnel, souvent absent)
    raw/vigilance/cartes/<timestamp_pipeline>/_manifest.json  source, heure du produit, contrôles

Deux sources, même format JSON :
  1. API temps réel (jour J, nécessite un compte portail-api.meteofrance.fr)
        https://public-api.meteofrance.fr/public/DPVigilance/v1/cartevigilance/encours
  2. Archive publique data.gouv.fr (depuis le 28/11/2022, sans authentification)
        https://files.data.gouv.fr/meteofrance/data/vigilance/metropole/AAAA/MM/JJ/hhmmss/CDP_CARTE_EXTERNE.json

Règles :
  - date = aujourd'hui ET identifiants présents -> API ; sinon -> archive.
  - archive : on garde le 1er produit publié entre 04:00 et 06:59 UTC (celui du matin, ~6 h locale),
    sinon le dernier avant 12:00 UTC, sinon le premier du jour.
  - idempotent : si le manifeste existe, rien à refaire (sauf --force).

Identifiants (dans .env, jamais dans Git) — l'un OU l'autre :
    METEOFRANCE_APPLICATION_ID=<chaîne base64 "Application ID" affichée sur le portail>   (OAuth2)
    METEOFRANCE_API_KEY=<clé API générée sur le portail>

Script autonome (requests ; boto3 pour S3). Stockage : S3 si S3_BUCKET est défini, sinon ./datalake

Usage :
    python meteofrance_vigilance.py --probe            # teste API + archive, n'écrit rien (à faire en 1er)
    python meteofrance_vigilance.py                    # aujourd'hui
    python meteofrance_vigilance.py --date 2025-01-15  # backfill depuis l'archive
    python meteofrance_vigilance.py --source archive   # forcer l'archive même pour aujourd'hui
"""
from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import re
import shutil
import time
from pathlib import Path
from datetime import date, datetime, timezone

import requests


log = logging.getLogger("ingest_vigilance")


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


# --------------------------------------------------------------------------- stockage / .env
def load_dotenv(path: str = ".env") -> None:
    """Charge un fichier .env simple (CLE=valeur) sans écraser les variables déjà définies."""
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


class Storage:
    def __init__(self) -> None:
        self.bucket = os.getenv("S3_BUCKET")
        if self.bucket:
            import boto3
            self.s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "eu-west-3"),
                                   endpoint_url=os.getenv("S3_ENDPOINT_URL") or None)   # MinIO
        else:
            self.root = Path(os.getenv("LOCAL_DATALAKE", "datalake"))

    # -- lecture / existence
    def exists(self, key: str) -> bool:
        if self.bucket:
            from botocore.exceptions import ClientError
            try:
                self.s3.head_object(Bucket=self.bucket, Key=key)
                return True
            except ClientError as e:
                if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                    return False
                raise
        return (self.root / key).exists()

    def get_bytes(self, key: str) -> bytes:
        if self.bucket:
            body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        else:
            body = (self.root / key).read_bytes()
        return gzip.decompress(body) if key.endswith(".gz") else body

    def get_json(self, key: str):
        return json.loads(self.get_bytes(key))

    # -- écriture
    def put_bytes(self, key: str, body: bytes, content_type: str = "application/octet-stream") -> int:
        if key.endswith(".gz"):
            body = gzip.compress(body, compresslevel=6)
        if self.bucket:
            extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType=content_type, **extra)
        else:
            p = self.root / key
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(body)
        return len(body)

    def put_json(self, key: str, obj) -> int:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        return self.put_bytes(key, body, "application/json")

    def delete_prefix(self, prefix: str) -> None:
        if self.bucket:
            pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix + "/")
            for page in pages:
                objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                if objs:
                    self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": objs})
        else:
            shutil.rmtree(self.root / prefix, ignore_errors=True)

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}" if self.bucket else str(self.root / key)

API_BASE = "https://public-api.meteofrance.fr/public/DPVigilance/v1"
TOKEN_URL = "https://portail-api.meteofrance.fr/token"
ARCHIVE_HOST = "https://files.data.gouv.fr"
ARCHIVE_BUCKET = "meteofrance"
ARCHIVE_PREFIX = "data/vigilance/metropole"
# Index officiel de l'archive : {AAAA: {MM: {JJ: {hhmmss: [fichiers]}}}}
ARCHIVE_INDEX_URL = "https://files.data.gouv.fr/meteofrance/data/vigilance/vigilance-hexagone-tree.json"
# (= redirection de https://www.data.gouv.fr/api/1/datasets/r/45659157-1b03-4071-8fc2-b52e9a33a908)
ARCHIVE_START = date(2022, 11, 28)

CARTE_FILE = "CDP_CARTE_EXTERNE.json"
TEXTES_FILE = "CDP_TEXTES_VIGILANCE.json"
MIN_DEPARTMENTS = 90           # la carte métropole couvre 96 départements (+ littoraux)
TIMEOUT_S = 60
LAYER, API, ENTITY = "raw", "vigilance", "cartes"
TS_RE = re.compile(r"^\d{8}T\d{6}Z$")      # convention de l'équipe : raw/<api>/<entité>/<timestamp>/
UA = {"User-Agent": "offgrid-safety-datalake (ISEP student project)"}

def pipeline_timestamp(pipeline_ts: str | None = None) -> str:
    """Dossier du run : timestamp de déclenchement fourni par Airflow (ex. 20261216T053000Z), sinon maintenant."""
    ts = pipeline_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if not TS_RE.match(ts):
        raise ValueError(f"pipeline_ts invalide {ts!r} (attendu AAAAMMJJTHHMMSSZ)")
    return ts



# --------------------------------------------------------------------------- API temps réel
class MeteoFranceAPI:
    """Accès au portail API Météo-France : clé API ou jeton OAuth2 (client credentials)."""

    def __init__(self) -> None:
        self.app_id = os.getenv("METEOFRANCE_APPLICATION_ID")
        self.api_key = os.getenv("METEOFRANCE_API_KEY")
        self.token: str | None = None
        self.token_exp = 0.0
        self.s = requests.Session()
        self.s.headers.update(UA)

    @property
    def available(self) -> bool:
        return bool(self.app_id or self.api_key)

    def _auth_headers(self) -> dict:
        if self.api_key:
            return {"apikey": self.api_key}
        if not self.token or time.time() > self.token_exp - 60:
            r = self.s.post(TOKEN_URL, data={"grant_type": "client_credentials"},
                            headers={"Authorization": f"Basic {self.app_id}"}, timeout=TIMEOUT_S)
            if r.status_code != 200:
                raise RuntimeError(f"jeton OAuth2 refusé ({r.status_code}) : vérifier METEOFRANCE_APPLICATION_ID")
            data = r.json()
            self.token = data["access_token"]
            self.token_exp = time.time() + int(data.get("expires_in", 3600))
        return {"Authorization": f"Bearer {self.token}"}

    def get(self, path: str) -> requests.Response:
        for attempt in (1, 2, 3):
            r = self.s.get(f"{API_BASE}{path}", headers={"accept": "*/*", **self._auth_headers()}, timeout=TIMEOUT_S)
            if r.status_code == 401 and not self.api_key and attempt == 1:
                self.token = None          # jeton expiré : on en redemande un
                continue
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(5 * attempt)
                continue
            return r
        return r


# --------------------------------------------------------------------------- archive data.gouv.fr
def _archive_url(d: date, hhmmss: str, filename: str) -> str:
    return f"{ARCHIVE_HOST}/{ARCHIVE_BUCKET}/{ARCHIVE_PREFIX}/{d:%Y/%m/%d}/{hhmmss}/{filename}"


def list_archive_day(s: requests.Session, d: date) -> dict[str, list[str]]:
    """{hhmmss: [fichiers]} pour un jour, lu dans l'index officiel de l'archive."""
    for attempt in (1, 2, 3):
        try:
            r = s.get(ARCHIVE_INDEX_URL, timeout=TIMEOUT_S)
            if r.status_code == 200:
                break
            err = f"HTTP {r.status_code}"
        except requests.RequestException as e:
            err = type(e).__name__
        log.warning("    index archive : %s (tentative %d/3)", err, attempt)
        time.sleep(5 * attempt)
    else:
        raise RuntimeError(f"index de l'archive inaccessible ({err}) : {ARCHIVE_INDEX_URL}")
    return r.json().get(f"{d:%Y}", {}).get(f"{d:%m}", {}).get(f"{d:%d}", {})


def pick_product(day: dict[str, list[str]]) -> str | None:
    """Choisit l'heure du produit 'carte' représentatif du matin."""
    hours = sorted(h for h, files in day.items() if CARTE_FILE in files)
    if not hours:
        return None
    for h in hours:
        if "040000" <= h <= "065959":
            return h
    before_noon = [h for h in hours if h < "120000"]
    return before_noon[-1] if before_noon else hours[0]


# --------------------------------------------------------------------------- contrôles
def check_carte(carte: dict) -> dict:
    """Vérifie le produit carte et retourne un résumé (couleur max par département pour J)."""
    product = carte.get("product") or {}
    periods = {p.get("echeance"): p for p in product.get("periods", [])}
    if "J" not in periods:
        raise ValueError("carte sans échéance J")
    depts = periods["J"].get("timelaps", {}).get("domain_ids", [])
    dep_codes = [d["domain_id"] for d in depts if len(str(d.get("domain_id", ""))) <= 3]   # hors littoraux (ex. 2910)
    if len(dep_codes) < MIN_DEPARTMENTS:
        raise ValueError(f"carte incomplète : {len(dep_codes)} départements")
    max_color = {d["domain_id"]: d.get("max_color_id") for d in depts}
    counts = {c: sum(1 for k in dep_codes if max_color[k] == c) for c in (1, 2, 3, 4)}
    return {
        "product_datetime": (carte.get("meta") or {}).get("product_datetime") or product.get("update_time"),
        "echeances": sorted(periods),
        "n_departements": len(dep_codes),
        "departements_par_couleur_J": {"vert": counts[1], "jaune": counts[2], "orange": counts[3], "rouge": counts[4]},
        "global_max_color_id": product.get("global_max_color_id"),
    }


# --------------------------------------------------------------------------- run
def run(run_date: date | None = None, source: str = "auto", force: bool = False,
        pipeline_ts: str | None = None) -> str:
    today = datetime.now(timezone.utc).date()
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    if run_date < ARCHIVE_START:
        raise ValueError(f"pas de données de Vigilance publiques avant le {ARCHIVE_START}")

    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"
    if store.exists(manifest_key) and not force:
        log.info("déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
        return store.uri(manifest_key)

    api = MeteoFranceAPI()
    use_api = source == "api" or (source == "auto" and run_date == today and api.available)
    if source == "api" and (run_date != today or not api.available):
        raise ValueError("l'API ne sert que le jour J et demande des identifiants (.env)")

    carte_raw = textes_raw = None
    origin, hhmmss, url = None, None, None

    log.info("[1/3] source : %s", "API temps réel (jour J)" if use_api else "archive data.gouv.fr")
    if use_api:
        r = api.get("/cartevigilance/encours")
        if r.status_code == 200:
            carte_raw, origin, url = r.content, "api", f"{API_BASE}/cartevigilance/encours"
            t = api.get("/textesvigilance/encours")
            if t.status_code == 200:
                textes_raw = t.content
            elif t.status_code == 404:
                log.info("produit textes absent (404 'no matching blob') : normal, ignoré")
            else:
                log.warning("textes : HTTP %s, ignoré", t.status_code)
        else:
            log.warning("API carte : HTTP %s (%s) -> bascule sur l'archive", r.status_code, r.text[:150])

    if carte_raw is None:
        with requests.Session() as s:
            s.headers.update(UA)
            log.info("    recherche du produit du matin dans l'archive (%s)", run_date)
            day = list_archive_day(s, run_date)
            log.info("    %d publications trouvées ce jour-là", len(day))
            hhmmss = pick_product(day)
            if not hhmmss:
                raise RuntimeError(f"aucun produit carte dans l'archive pour le {run_date} "
                                   f"(jours manquants connus : 2025-10-01 au 2025-10-03)")
            url = _archive_url(run_date, hhmmss, CARTE_FILE)
            log.info("    produit retenu : %s UTC -> %s", hhmmss, url)
            r = s.get(url, timeout=TIMEOUT_S)
            r.raise_for_status()
            carte_raw, origin = r.content, "archive"
            if TEXTES_FILE in day.get(hhmmss, []):
                t = s.get(_archive_url(run_date, hhmmss, TEXTES_FILE), timeout=TIMEOUT_S)
                if t.status_code == 200:
                    textes_raw = t.content

    log.info("[2/3] contrôles qualité du produit carte (%d Ko)", len(carte_raw) // 1024)
    carte = json.loads(carte_raw)
    summary = check_carte(carte)

    # Le produit "textes" peut être plus ancien que la carte : on ne le garde que s'il correspond.
    textes_ok = False
    if textes_raw:
        try:
            pt = (json.loads(textes_raw).get("meta") or {}).get("product_datetime")
            textes_ok = pt == summary["product_datetime"]
            if not textes_ok:
                log.info("textes décalés (%s vs carte %s) : ignorés", pt, summary["product_datetime"])
        except ValueError:
            log.warning("textes illisibles : ignorés")

    log.info("[3/3] écriture -> %s", store.uri(prefix))
    if force:
        store.delete_prefix(prefix)
    store.put_bytes(f"{prefix}/carte.json", carte_raw, "application/json")       # brut, tel que reçu
    if textes_ok:
        store.put_bytes(f"{prefix}/textes.json", textes_raw, "application/json")

    store.put_json(manifest_key, {
        "source": "meteofrance-vigilance",
        "run_date": run_date.isoformat(),
        "pipeline_ts": ts,
        "origin": origin,                       # api | archive
        "url": url,
        "archive_hhmmss_utc": hhmmss,
        "files": [f"{prefix}/carte.json"] + ([f"{prefix}/textes.json"] if textes_ok else []),
        "quality": summary,
        "attribution": "Source : Météo-France — Vigilance (Licence Ouverte Etalab 2.0)",
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    c = summary["departements_par_couleur_J"]
    log.info("%s | source %s | produit %s | %d départements | vert %d, jaune %d, orange %d, rouge %d | %s",
             run_date, origin, summary["product_datetime"], summary["n_departements"],
             c["vert"], c["jaune"], c["orange"], c["rouge"], store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, origine=origin, departements=summary["n_departements"],
                                             vert=c["vert"], jaune=c["jaune"], orange=c["orange"], rouge=c["rouge"],
                                             manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def probe(d: date | None = None) -> None:
    """Vérifie l'accès (API si identifiants, puis archive) sans rien écrire."""
    d = d or datetime.now(timezone.utc).date()
    api = MeteoFranceAPI()
    if api.available:
        r = api.get("/cartevigilance/encours")
        log.info("API temps réel : HTTP %s (%d octets)", r.status_code, len(r.content))
        if r.status_code == 200:
            log.info("    %s", {k: v for k, v in check_carte(r.json()).items() if k != "departements"})
    else:
        log.info("API temps réel : pas d'identifiants dans .env -> l'archive sera utilisée")
    with requests.Session() as s:
        s.headers.update(UA)
        day = list_archive_day(s, d)
        log.info("archive %s : %d publications %s", d, len(day), sorted(day)[:8])
        hh = pick_product(day)
        if not hh:
            log.warning("archive %s : aucun produit carte (le jour J peut ne pas encore être publié : "
                        "essayer --date d'hier)", d)
            return
        r = s.get(_archive_url(d, hh, CARTE_FILE), timeout=TIMEOUT_S)
        log.info("produit retenu %s UTC : HTTP %s (%d Ko)", hh, r.status_code, len(r.content) // 1024)
        r.raise_for_status()
        summ = check_carte(r.json())
        log.info("    %s", {k: v for k, v in summ.items() if k != "departements"})


def main() -> None:
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion Vigilance Météo-France -> raw")
    ap.add_argument("--date", type=date.fromisoformat, help="YYYY-MM-DD (défaut : aujourd'hui UTC)")
    ap.add_argument("--source", choices=["auto", "api", "archive"], default="auto")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--probe", action="store_true", help="teste l'accès, n'écrit rien")
    a = ap.parse_args()
    if a.probe:
        probe(a.date)
        return
    run(a.date, a.source, a.force)


if __name__ == "__main__":
    main()
