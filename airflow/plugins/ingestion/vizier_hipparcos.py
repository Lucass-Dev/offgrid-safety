"""
Ingestion Hipparcos (ESA) via VizieR (CDS Strasbourg) -> couche raw du data lake.

Rôle dans Beacon : « Sans réseau ni boussole, où est le nord ? ». On récupère les étoiles visibles
à l'œil nu et les étoiles repères (Polaire, Grande Ourse, Cassiopée, Orion...). Plus tard, Skyfield
calcule depuis chaque zone blanche, à l'heure de la nuit, lesquelles sont visibles et dans quelle
direction (hauteur / azimut), croisé avec la météo (ciel dégagé ?).

SOURCE (sans clé) — même catalogue, serveurs essayés dans l'ordre :
    1. TAP du CDS (requête ADQL, réponse JSON)
         https://tapvizier.cds.unistra.fr/TAPVizieR/tap/sync
    2. Interface ASU (TSV) des miroirs VizieR : CDS, Harvard (CfA), Japon (NAOJ)
    Table I/239/hip_main : catalogue Hipparcos, 118 218 étoiles ; on garde ~200 étoiles (V < 3)
    + 33 repères de navigation toujours inclus. Positions ICRS à l'époque J1991.25.
    Licence CC BY-NC 3.0 IGO — mention obligatoire « Credit: ESA ».

ÉCRIT :
    raw/vizier/etoiles/<timestamp_pipeline>/stars.json (ou stars.tsv si un miroir ASU a répondu)
    raw/vizier/etoiles/<timestamp_pipeline>/_manifest.json      écrit en DERNIER

DONNÉE DE RÉFÉRENCE : le catalogue ne change pas. Si une ingestion complète avec la même requête
existe déjà (n'importe quel run précédent), le run ne refait rien (0 appel) ; --force pour réingérer.
Contrôles : colonnes, 33 repères présents, positions valides, Polaire à δ > 89°, magnitudes cohérentes.

STOCKAGE : S3 si S3_BUCKET est défini (S3_ENDPOINT_URL pour MinIO), sinon ./datalake (ou LOCAL_DATALAKE).

Usage :
    python vizier_hipparcos.py --probe     # 1 petite requête (la Polaire) : quel serveur répond, n'écrit rien
    python vizier_hipparcos.py             # étoiles V < 3 + repères de navigation
    python vizier_hipparcos.py --vmag 4    # plus d'étoiles (~500)
    python vizier_hipparcos.py --force     # réingérer même si la référence existe
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_vizier")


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
TAP_ENDPOINTS = [
    "https://tapvizier.cds.unistra.fr/TAPVizieR/tap/sync",   # (u-strasbg.fr abandonné en 2026)
]
ASU_MIRRORS = [
    "https://vizier.cds.unistra.fr/viz-bin/asu-tsv",
    "https://vizier.cfa.harvard.edu/viz-bin/asu-tsv",     # Harvard (CfA)
    "https://vizier.nao.ac.jp/viz-bin/asu-tsv",           # Japon (NAOJ)
]
TABLE = "I/239/hip_main"
COLUMNS = ["HIP", "RAICRS", "DEICRS", "Vmag", "pmRA", "pmDE", "Plx", "B-V", "SpType"]
DEFAULT_VMAG = 3.0         # < 3 : bien visibles même en ville ou sous la Lune
ASU_MIN_VMAG = 3.5         # l'ASU ne sait pas filtrer par liste : on prend V < 3,5 (couvre tous les repères)
EPOCH = 1991.25            # époque des positions Hipparcos (Skyfield applique le mouvement propre)

# Repères de navigation (toujours inclus) : HIP -> (nom, constellation, usage)
NAV_STARS = {
    # Nord : la Polaire, et les constellations qui permettent de la retrouver
    11767: ("Polaris", "Petite Ourse", "nord (à moins de 1° du pôle)"),
    72607: ("Kochab", "Petite Ourse", "nord"),
    54061: ("Dubhe", "Grande Ourse", "pointeur vers la Polaire"),
    53910: ("Merak", "Grande Ourse", "pointeur vers la Polaire"),
    58001: ("Phecda", "Grande Ourse", "nord"),
    59774: ("Megrez", "Grande Ourse", "nord"),
    62956: ("Alioth", "Grande Ourse", "nord"),
    65378: ("Mizar", "Grande Ourse", "nord"),
    67301: ("Alkaid", "Grande Ourse", "nord"),
    746: ("Caph", "Cassiopée", "nord (quand la Grande Ourse est basse)"),
    3179: ("Schedar", "Cassiopée", "nord"),
    4427: ("Navi", "Cassiopée", "nord"),
    6686: ("Ruchbah", "Cassiopée", "nord"),
    8886: ("Segin", "Cassiopée", "nord"),
    # Orion : la ceinture se lève à l'est et se couche à l'ouest (hiver)
    25930: ("Mintaka", "Orion", "est / ouest"),
    26311: ("Alnilam", "Orion", "est / ouest"),
    26727: ("Alnitak", "Orion", "est / ouest"),
    24436: ("Rigel", "Orion", "repère"),
    27989: ("Bételgeuse", "Orion", "repère"),
    # Étoiles les plus brillantes (repères faciles toute l'année)
    32349: ("Sirius", "Grand Chien", "sud (hiver)"),
    91262: ("Véga", "Lyre", "triangle d'été"),
    102098: ("Deneb", "Cygne", "triangle d'été"),
    97649: ("Altaïr", "Aigle", "triangle d'été"),
    69673: ("Arcturus", "Bouvier", "repère"),
    24608: ("Capella", "Cocher", "repère"),
    21421: ("Aldébaran", "Taureau", "repère"),
    37279: ("Procyon", "Petit Chien", "repère"),
    37826: ("Pollux", "Gémeaux", "repère"),
    36850: ("Castor", "Gémeaux", "repère"),
    49669: ("Régulus", "Lion", "repère"),
    65474: ("Spica", "Vierge", "repère"),
    80763: ("Antarès", "Scorpion", "sud (été)"),
    113368: ("Fomalhaut", "Poisson austral", "sud (automne)"),
}
POLARIS = 11767
TIMEOUT_S = (10, 120)      # 10 s pour se connecter (injoignable -> serveur suivant), 120 s pour répondre
MAX_RETRIES = 2            # par serveur
LAYER, API, ENTITY = "raw", "vizier", "etoiles"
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


# =========================================================================== réseau
class Heartbeat:
    """Pendant une attente longue (requête TAP), affiche toutes les 10 s que le script tourne toujours."""

    def __init__(self, label: str, every_s: float = 10.0) -> None:
        self.label, self.every_s, self.stop = label, every_s, threading.Event()

    def _loop(self) -> None:
        t0 = time.monotonic()
        while not self.stop.wait(self.every_s):
            log.info("    %s… %.0f s", self.label, time.monotonic() - t0)

    def __enter__(self) -> "Heartbeat":
        threading.Thread(target=self._loop, daemon=True).start()
        return self

    def __exit__(self, *exc) -> None:
        self.stop.set()


def _short(e: Exception) -> str:
    """Résume une erreur réseau (les messages urllib3 font plusieurs lignes)."""
    msg = str(e)
    for key in ("timed out", "Failed to resolve", "Name or service not known", "Connection refused",
                "Connection reset", "SSL", "Max retries"):
        if key in msg:
            return f"{type(e).__name__} ({key})"
    return f"{type(e).__name__} ({msg[:100]})"


def _request(method: str, url: str, **kw) -> bytes:
    """Requête avec nouvel essai ; ConnectionError si le serveur ne donne pas de réponse exploitable
    (injoignable, page d'erreur, maintenance...) -> le serveur suivant est essayé."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with Heartbeat("en attente de la réponse"):
                r = requests.request(method, url, headers=UA, timeout=TIMEOUT_S, **kw)
            if r.status_code == 200:
                log.info("    HTTP 200 | %d Ko reçus", len(r.content) // 1024)
                return r.content
            err = f"HTTP {r.status_code}"
            if r.status_code not in (429, 500, 502, 503, 504):     # 404, 403... : inutile d'insister
                log.warning("    %s : serveur suivant", err)
                raise ConnectionError(f"{url} : {err}")
        except requests.RequestException as e:
            err = _short(e)
            if isinstance(e, requests.ConnectTimeout):           # injoignable : on n'insiste pas
                log.warning("    %s : serveur suivant", err)
                raise ConnectionError(f"{url} : {err}")
        if attempt < MAX_RETRIES:
            log.warning("    tentative %d/%d échouée : %s, nouvel essai dans 5 s", attempt, MAX_RETRIES, err)
            time.sleep(5)
        else:
            log.warning("    tentative %d/%d échouée : %s", attempt, MAX_RETRIES, err)
    raise ConnectionError(f"{url} : {err}")


# =========================================================================== requêtes + lecture
def build_adql(vmag: float, top_polaris: bool = False) -> str:
    cols = ", ".join(f'"{c}"' for c in COLUMNS)
    if top_polaris:
        return f'SELECT {cols} FROM "{TABLE}" WHERE "HIP" = {POLARIS}'
    hips = ", ".join(str(h) for h in sorted(NAV_STARS))
    return f'SELECT {cols} FROM "{TABLE}" WHERE "Vmag" < {vmag} OR "HIP" IN ({hips}) ORDER BY "Vmag"'


def parse_json(body: bytes) -> tuple[list[str], list[list]]:
    try:
        data = json.loads(body)
    except ValueError:
        raise RuntimeError(f"réponse TAP non JSON (erreur ADQL ?) : {body[:300]!r}")
    return [m.get("name") for m in data.get("metadata", [])], data.get("data", [])


def parse_tsv(body: bytes) -> tuple[list[str], list[list]]:
    """ASU-TSV : lignes '#' = commentaires, puis en-tête, unités, tirets, données."""
    lines = [l for l in body.decode("utf-8", "replace").splitlines() if l.strip() and not l.startswith("#")]
    if len(lines) < 4:
        raise RuntimeError(f"réponse TSV inattendue : {body[:300]!r}")
    cols = [c.strip() for c in lines[0].split("\t")]
    rows = []
    for line in lines[3:]:                                 # saute en-tête, unités, tirets
        row = []
        for c, v in zip(cols, (x.strip() for x in line.split("\t"))):
            if v == "":
                row.append(None)
            elif c == "SpType":
                row.append(v)
            else:
                try:
                    row.append(int(v) if c == "HIP" else float(v))
                except ValueError:
                    row.append(v)
        rows.append(row)
    return cols, rows


def fetch(vmag: float, probe_only: bool = False) -> dict:
    """Essaie chaque serveur jusqu'au premier qui répond. Retourne réponse brute + lignes lues."""
    tried = []
    for url in TAP_ENDPOINTS:
        log.info("    serveur TAP : %s", url)
        adql = build_adql(vmag, probe_only)
        try:
            body = _request("POST", url, data={"REQUEST": "doQuery", "LANG": "ADQL",
                                               "FORMAT": "json", "QUERY": adql})
        except ConnectionError as e:
            tried.append(str(e))
            continue
        cols, rows = parse_json(body)
        return {"raw": body, "cols": cols, "rows": rows, "url": url, "fmt": "json", "query": adql}
    for url in ASU_MIRRORS:
        log.info("    miroir VizieR (ASU) : %s", url)
        lim = 2.1 if probe_only else max(vmag, ASU_MIN_VMAG)       # Polaire : V = 1,97
        params = {"-source": TABLE, "-out": ",".join(COLUMNS), "-out.max": "unlimited",
                  "-oc.form": "dec", "Vmag": f"<{lim}"}
        try:
            body = _request("GET", url, params=params)
        except ConnectionError as e:
            tried.append(str(e))
            continue
        cols, rows = parse_tsv(body)
        return {"raw": body, "cols": cols, "rows": rows, "url": url, "fmt": "tsv",
                "query": f"ASU -source={TABLE} Vmag<{lim} (puis filtre V<{vmag} ou repère)"}
    raise RuntimeError("aucun serveur VizieR joignable :\n  " + "\n  ".join(tried))


def select_stars(cols: list[str], rows: list[list], vmag: float) -> list[dict]:
    """Garde V < vmag + repères (la réponse ASU contient un peu plus d'étoiles que demandé)."""
    recs = [dict(zip(cols, r)) for r in rows]
    return [r for r in recs if r.get("HIP") is not None and
            (int(r["HIP"]) in NAV_STARS or (r.get("Vmag") is not None and float(r["Vmag"]) < vmag))]


# =========================================================================== contrôles
def check(cols: list[str], stars: list[dict], vmag: float) -> dict:
    missing = [c for c in COLUMNS if c not in cols]
    if missing:
        raise ValueError(f"colonnes absentes {missing} (reçu : {cols}) : lancer --probe")
    if not stars:
        raise ValueError("aucune étoile renvoyée")
    hips = {int(r["HIP"]) for r in stars}
    nav_missing = [NAV_STARS[h][0] for h in NAV_STARS if h not in hips]
    if nav_missing:
        raise ValueError(f"repères de navigation absents : {nav_missing}")
    bad = [r["HIP"] for r in stars if r["RAICRS"] is None or r["DEICRS"] is None
           or not 0 <= float(r["RAICRS"]) < 360 or not -90 <= float(r["DEICRS"]) <= 90]
    if bad:
        raise ValueError(f"{len(bad)} étoiles sans position valide (ex. HIP {bad[:5]})")
    polaris = next(r for r in stars if int(r["HIP"]) == POLARIS)
    if float(polaris["DEICRS"]) < 89:
        raise ValueError(f"Polaire à δ = {polaris['DEICRS']}° : colonnes ou unités inattendues")
    mags = [float(r["Vmag"]) for r in stars if r["Vmag"] is not None]
    if not -1.6 < min(mags) < -1.2:                    # la plus brillante = Sirius, V = -1,44
        raise ValueError(f"magnitude minimale {min(mags)} incohérente (Sirius attendu à -1,44)")
    return {
        "stars": len(stars),
        "vmag_limit": vmag,
        "vmag_min": min(mags), "vmag_max": max(mags),
        "nav_stars_found": len(NAV_STARS),
        "without_proper_motion": sum(1 for r in stars if r["pmRA"] is None or r["pmDE"] is None),
        "without_color": sum(1 for r in stars if r["B-V"] is None),
        "polaris_dec_deg": float(polaris["DEICRS"]),
    }


# =========================================================================== run
def query_fingerprint(vmag: float) -> str:
    return hashlib.sha256(f"{TABLE}|{COLUMNS}|{vmag}|{sorted(NAV_STARS)}".encode()).hexdigest()[:16]


def existing_reference(store: Storage, fp: str) -> str | None:
    """Ingestion complète déjà présente avec la même requête (n'importe quelle date)."""
    base = f"{LAYER}/{API}/{ENTITY}"
    for d in reversed(store.list_dirs(base)):
        key = f"{base}/{d}/_manifest.json"
        if store.exists(key) and store.get_json(key).get("query_fingerprint") == fp:
            return key
    return None


def run(run_date: date | None = None, vmag: float = DEFAULT_VMAG, force: bool = False,
        pipeline_ts: str | None = None) -> str:
    """Point d'entrée (CLI et tâche Airflow). Retourne l'emplacement du manifeste."""
    t0 = time.monotonic()
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"
    fp = query_fingerprint(vmag)

    log.info("[1/4] étoiles V < %g + %d repères de navigation (catalogue %s)", vmag, len(NAV_STARS), TABLE)
    if force:
        store.delete_prefix(prefix)
    else:
        ref = existing_reference(store, fp)
        if ref:
            log.info("    référence déjà ingérée (%s) : le catalogue ne change pas, rien à faire", store.uri(ref))
            return store.uri(ref)

    log.info("[2/4] interrogation de VizieR")
    res = fetch(vmag)
    stars = select_stars(res["cols"], res["rows"], vmag)
    log.info("    %d lignes reçues -> %d étoiles retenues (format %s)", len(res["rows"]), len(stars), res["fmt"])

    log.info("[3/4] contrôles qualité (colonnes, repères, positions, Polaire, magnitudes)")
    quality = check(res["cols"], stars, vmag)
    log.info("    OK : V de %.2f à %.2f | %d repères | Polaire δ = %.3f° | %d sans mouvement propre",
             quality["vmag_min"], quality["vmag_max"], quality["nav_stars_found"],
             quality["polaris_dec_deg"], quality["without_proper_motion"])

    key = f"{prefix}/stars.{res['fmt']}"
    log.info("[4/4] écriture -> %s", store.uri(prefix))
    size = store.put_bytes(key, res["raw"], "application/json" if res["fmt"] == "json"
                           else "text/tab-separated-values")
    store.put_json(manifest_key, {
        "source": "vizier-hipparcos", "run_date": run_date.isoformat(), "pipeline_ts": ts,
        "endpoint": res["url"], "format": res["fmt"], "table": TABLE, "query": res["query"],
        "query_fingerprint": fp, "epoch": EPOCH, "columns": res["cols"],
        "nav_stars": {str(h): {"name": n, "constellation": c, "use": u} for h, (n, c, u) in NAV_STARS.items()},
        "files": [key], "bytes": size, "quality": quality,
        "note": "réponse brute du serveur ; en ASU (TSV), quelques étoiles V < 3,5 en plus : filtrer à la lecture",
        "attribution": "Credit: ESA — Hipparcos catalogue (ESA SP-1200), via VizieR (CDS Strasbourg), "
                       "CC BY-NC 3.0 IGO",
        "duration_s": round(time.monotonic() - t0, 1),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %.1f s | %d étoiles | %d repères | %d Ko | %s", time.monotonic() - t0,
             quality["stars"], quality["nav_stars_found"], size // 1024, store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, etoiles=quality["stars"], reperes=quality["nav_stars_found"],
                                             serveur=res["url"], duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def probe() -> None:
    """1 petite requête (la Polaire) sur le premier serveur qui répond : n'écrit rien."""
    res = fetch(DEFAULT_VMAG, probe_only=True)
    missing = [c for c in COLUMNS if c not in res["cols"]]
    pol = [dict(zip(res["cols"], r)) for r in res["rows"] if r and int(r[0]) == POLARIS]
    log.info("serveur OK : %s (%s) | colonnes manquantes : %s", res["url"], res["fmt"], missing or "aucune")
    log.info("Polaire : %s", pol[0] if pol else "introuvable")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion Hipparcos (VizieR) -> raw/vizier/etoiles/")
    ap.add_argument("--probe", action="store_true", help="1 petite requête, n'écrit rien")
    ap.add_argument("--vmag", type=float, default=DEFAULT_VMAG, help=f"magnitude limite (défaut {DEFAULT_VMAG})")
    ap.add_argument("--date", type=date.fromisoformat)
    ap.add_argument("--force", action="store_true", help="réingérer même si la référence existe")
    a = ap.parse_args()
    if a.probe:
        probe()
        return
    run(a.date, a.vmag, a.force)


if __name__ == "__main__":
    main()
