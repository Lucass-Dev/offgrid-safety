"""
Ingestion ARCEP — cartes de couverture mobile théorique (France métropolitaine) -> couche raw.

Rôle dans Beacon : savoir, opérateur par opérateur, où le réseau passe (4G data, 2G/3G voix) ;
ce qui n'est couvert par AUCUN opérateur = zone blanche, là où Beacon doit prendre le relais
(satellite d'urgence + météo + étoiles). Croisé avec l'ANFR (antennes réelles) dans la couche enriched.

SOURCE (sans clé, stockage objet public OVH, API S3) :
    https://arcep.s3.rbx.io.cloud.ovh.net/?list-type=2&prefix=mobile/couvertures_theoriques/
    Un dossier par trimestre (ex. 2026_T2/Metropole/...), un fichier par opérateur et techno :
        <AAAA>_T<n>_couv_Metropole_<OP>_<techno>_<usage>.gpkg.7z   (GeoPackage compressé, Lambert-93)
    4G data : publiée chaque trimestre ; 2G3G voix : semestrielle (T2, T4).
    Codes opérateur dans les noms de fichiers : OF (Orange), SFR0 (SFR), FREE (Free), BOUY (Bouygues) — vérifier avec --list. La 2G seule de Free n'est plus publiée
    depuis 2024 T4 -> on prend 2G3G voix (2G et 3G réunies), disponible pour les 4 opérateurs.
    Licence Ouverte Etalab 2.0 — « Source : Arcep ».

ÉCRIT (fichiers tels que publiés : la couche raw ne transforme rien) :
    raw/arcep/couverture/<timestamp_pipeline>/<techno>_<usage>/<fichier>.gpkg.7z
    raw/arcep/couverture/<timestamp_pipeline>/_manifest.json      écrit en DERNIER (trimestres sources indiqués dedans)

GARANTIES : dernier trimestre trouvé automatiquement pour chaque produit ; si un run précédent a déjà
ingéré exactement ces fichiers, rien n'est retéléchargé (l'ARCEP ne publie qu'une fois par trimestre) ;
reprise (fichier déjà présent avec la bonne taille = sauté) ; contrôle taille + MD5 (ETag S3) ; progression.
Volume : ~2 Go (4 opérateurs x 2 produits, 150-350 Mo chacun).

STOCKAGE : S3 si S3_BUCKET est défini (S3_ENDPOINT_URL pour MinIO), sinon ./datalake (ou LOCAL_DATALAKE).

Usage :
    python arcep_couverture.py --list                   # trimestres + fichiers + tailles, ne télécharge rien
    python arcep_couverture.py --products 4G_data --operators OF    # petit test (1 fichier)
    python arcep_couverture.py                          # 4G data + 2G3G voix, 4 opérateurs (~2 Go)
    python arcep_couverture.py --quarter 2025_T4        # un trimestre précis
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import tempfile
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_arcep")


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

ENDPOINT = "https://arcep.s3.rbx.io.cloud.ovh.net"
ROOT_PREFIX = "mobile/couvertures_theoriques/"
ZONE = "Metropole"
DEFAULT_PRODUCTS = ["4G_data", "2G3G_voix"]
QUARTER_RE = re.compile(r"^(\d{4})_T([1-4])$")
FILE_RE = re.compile(r"^(\d{4})_T([1-4])_couv_Metropole_([A-Z0-9]+)_([0-9G]+)_(data|voix)(?:\.gpkg)?\.7z$")
QUARTER_END = {"1": "0331", "2": "0630", "3": "0930", "4": "1231"}
MIN_SIZE = 10 * 1024 * 1024       # un fichier métropole fait au moins 10 Mo ; en dessous = anomalie
CHUNK = 1024 * 1024
TIMEOUT_S = 120
MAX_RETRIES = 4
LAYER, API, ENTITY = "raw", "arcep", "couverture"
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

    def size(self, key: str) -> int | None:
        if not self.bucket:
            p = self.root / key
            return p.stat().st_size if p.exists() else None
        from botocore.exceptions import ClientError
        try:
            return self.s3.head_object(Bucket=self.bucket, Key=key)["ContentLength"]
        except ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def exists(self, key: str) -> bool:
        return self.size(key) is not None

    def get_json(self, key: str):
        if self.bucket:
            return json.loads(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read())
        return json.loads((self.root / key).read_bytes())

    def put_json(self, key: str, obj) -> None:
        body = json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8")
        if self.bucket:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=body, ContentType="application/json")
        else:
            p = self.root / key
            p.parent.mkdir(parents=True, exist_ok=True)
            p.with_suffix(".tmp").write_bytes(body)
            p.with_suffix(".tmp").replace(p)

    def put_file(self, key: str, path: Path) -> None:
        """Déplace un fichier temporaire complet vers sa place finale (jamais de fichier à moitié écrit)."""
        if self.bucket:
            self.s3.upload_file(str(path), self.bucket, key)      # multipart automatique au-delà de 8 Mo
            path.unlink()
        else:
            dest = self.root / key
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(dest))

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

    def tmp_dir(self) -> Path:
        if self.bucket:
            return Path(tempfile.gettempdir())
        d = self.root / ".tmp"
        d.mkdir(parents=True, exist_ok=True)
        return d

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


# =========================================================================== listing ARCEP (API S3)
def _get(s: requests.Session, url: str, **kw) -> requests.Response:
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = s.get(url, timeout=TIMEOUT_S, **kw)
            if r.status_code < 500 and r.status_code != 429:
                r.raise_for_status()
                return r
            err = f"HTTP {r.status_code}"
        except requests.HTTPError:
            raise
        except requests.RequestException as e:
            err = type(e).__name__
        if attempt == MAX_RETRIES:
            raise RuntimeError(f"ARCEP inaccessible après {MAX_RETRIES} tentatives ({err}) : {url}")
        log.warning("    %s, nouvel essai dans %d s", err, 2 ** attempt)
        time.sleep(2 ** attempt)
    raise AssertionError


def list_s3(s: requests.Session, prefix: str, delimiter: str | None = None) -> tuple[list[dict], list[str]]:
    """Listing S3 v2 paginé : (objets {key,size,etag}, sous-dossiers)."""
    objects, prefixes, token = [], [], None
    while True:
        params = {"list-type": "2", "prefix": prefix}
        if delimiter:
            params["delimiter"] = delimiter
        if token:
            params["continuation-token"] = token
        root = ET.fromstring(_get(s, f"{ENDPOINT}/", params=params).content)
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
        for c in root.findall(f"{ns}Contents"):
            objects.append({"key": c.findtext(f"{ns}Key"), "size": int(c.findtext(f"{ns}Size") or 0),
                            "etag": (c.findtext(f"{ns}ETag") or "").strip('"')})
        prefixes += [p.findtext(f"{ns}Prefix") for p in root.findall(f"{ns}CommonPrefixes")]
        if (root.findtext(f"{ns}IsTruncated") or "false").lower() != "true":
            return objects, prefixes
        token = root.findtext(f"{ns}NextContinuationToken")


def list_quarters(s: requests.Session) -> list[str]:
    """Trimestres publiés (AAAA_Tn), du plus récent au plus ancien ('last' et 'archives' ignorés)."""
    _, prefixes = list_s3(s, ROOT_PREFIX, "/")
    q = [p[len(ROOT_PREFIX):].strip("/") for p in prefixes]
    q = [x for x in q if QUARTER_RE.match(x)]
    if not q:
        raise RuntimeError(f"aucun trimestre trouvé sous {ENDPOINT}/{ROOT_PREFIX}")
    return sorted(q, reverse=True)


def list_files(s: requests.Session, quarter: str) -> list[dict]:
    """Fichiers métropole d'un trimestre, avec opérateur / techno / usage extraits du nom."""
    objects, _ = list_s3(s, f"{ROOT_PREFIX}{quarter}/{ZONE}/")
    out = []
    for o in objects:
        name = o["key"].rsplit("/", 1)[-1]
        m = FILE_RE.match(name)
        if m:
            out.append({**o, "name": name, "quarter": quarter, "operator": m.group(3),
                        "product": f"{m.group(4)}_{m.group(5)}"})
    return out


def select(s: requests.Session, products: list[str], operators: list[str] | None,
           quarter: str | None) -> dict[str, list[dict]]:
    """Pour chaque produit : les fichiers du trimestre demandé, sinon du plus récent qui le contient."""
    quarters = [quarter] if quarter else list_quarters(s)
    chosen: dict[str, list[dict]] = {}
    cache: dict[str, list[dict]] = {}
    for prod in products:
        for q in quarters[:8]:                     # 2G3G est semestrielle : on remonte au besoin
            files = cache.setdefault(q, list_files(s, q))
            sel = [f for f in files if f["product"] == prod and (not operators or f["operator"] in operators)]
            if sel:
                chosen[prod] = sorted(sel, key=lambda f: f["operator"])
                break
        else:
            raise RuntimeError(f"produit {prod} introuvable (trimestres testés : {quarters[:8]})")
    return chosen


def quarter_date(quarter: str) -> str:
    y, t = QUARTER_RE.match(quarter).groups()
    return f"{y}{QUARTER_END[t]}"


# =========================================================================== téléchargement
def _fmt(seconds: float) -> str:
    s = int(seconds)
    return f"{s // 60} min {s % 60:02d} s" if s >= 60 else f"{s} s"


def download(s: requests.Session, f: dict, tmp: Path, done_before: int, total: int, t0: float) -> str:
    """Télécharge en flux vers `tmp` (progression toutes les 5 s) et renvoie le MD5."""
    url = f"{ENDPOINT}/{f['key']}"
    for attempt in range(1, MAX_RETRIES + 1):
        md5, got, last = hashlib.md5(), 0, time.monotonic()
        try:
            with s.get(url, stream=True, timeout=TIMEOUT_S) as r, open(tmp, "wb") as out:
                r.raise_for_status()
                for chunk in r.iter_content(CHUNK):
                    out.write(chunk)
                    md5.update(chunk)
                    got += len(chunk)
                    now = time.monotonic()
                    if now - last >= 5:
                        last = now
                        done = done_before + got
                        rate = done / max(now - t0, 1e-6)
                        log.info("    %s %s | %s", f["name"], bar(got, f["size"]),
                                 kv(source=API, fichier_mo=f"{got >> 20}/{f['size'] >> 20}",
                                    total_pct=round(100 * done / max(total, 1)), debit=f"{rate / 1e6:.1f}Mo/s",
                                    reste=fmt_s((total - done) / max(rate, 1))))
            if got != f["size"]:
                raise IOError(f"taille reçue {got} != annoncée {f['size']}")
            return md5.hexdigest()
        except (requests.RequestException, IOError) as e:
            if attempt == MAX_RETRIES:
                raise RuntimeError(f"{f['name']} : échec après {MAX_RETRIES} tentatives ({e})")
            log.warning("    %s : %s, nouvel essai dans %d s", f["name"], e, 5 * attempt)
            time.sleep(5 * attempt)
    raise AssertionError


# =========================================================================== run
def previous_ingestion(store: Storage, source_keys: list[str], ts: str) -> str | None:
    """Manifeste d'un run précédent contenant exactement les mêmes fichiers ARCEP (même trimestre)."""
    base = f"{LAYER}/{API}/{ENTITY}"
    for d in reversed(store.list_dirs(base)):
        key = f"{base}/{d}/_manifest.json"
        if d != ts and TS_RE.match(d) and store.exists(key):
            if sorted(x["source_key"] for x in store.get_json(key).get("files", [])) == sorted(source_keys):
                return key
    return None


def run(run_date: date | None = None, products: list[str] | None = None, operators: list[str] | None = None,
        quarter: str | None = None, force: bool = False, pipeline_ts: str | None = None) -> str:
    """Point d'entrée (CLI et tâche Airflow). Retourne l'emplacement du manifeste."""
    t0 = time.monotonic()
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    products = products or DEFAULT_PRODUCTS
    store = Storage()

    with requests.Session() as s:
        s.headers.update(UA)
        log.info("[1/4] recherche du dernier trimestre publié (%s)", ", ".join(products))
        chosen = select(s, products, operators, quarter)
        prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
        manifest_key = f"{prefix}/_manifest.json"
        files = [f for fs in chosen.values() for f in fs]
        total = sum(f["size"] for f in files)
        for prod, fs in chosen.items():
            log.info("    %-10s trimestre %s | %s", prod, fs[0]["quarter"],
                     ", ".join(f"{f['operator']} {f['size'] >> 20} Mo" for f in fs))

        if force:
            store.delete_prefix(prefix)
        else:
            if store.exists(manifest_key):
                log.info("    déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
                return store.uri(manifest_key)
            prev = previous_ingestion(store, [f["key"] for f in files], ts)
            if prev:
                log.info("    ces fichiers sont déjà ingérés (%s) : pas de nouveau trimestre, rien à faire",
                         store.uri(prev))
                return store.uri(prev)

        log.info("[2/4] téléchargement : %d fichiers, %.2f Go -> %s", len(files), total / 1e9, store.uri(prefix))
        written, done, reused = [], 0, 0
        for i, f in enumerate(files, 1):
            key = f"{prefix}/{f['product']}/{f['name']}"
            if store.size(key) == f["size"]:
                log.info("    (%d/%d) %s déjà présent, repris", i, len(files), f["name"])
                md5, reused = None, reused + 1
            else:
                log.info("    (%d/%d) %s (%d Mo)", i, len(files), f["name"], f["size"] >> 20)
                tmp = store.tmp_dir() / (f["name"] + ".part")
                md5 = download(s, f, tmp, done, total, t0)
                if "-" not in f["etag"] and f["etag"] and md5 != f["etag"]:
                    tmp.unlink(missing_ok=True)
                    raise ValueError(f"{f['name']} : MD5 {md5} != ETag {f['etag']} (fichier corrompu)")
                store.put_file(key, tmp)
            done += f["size"]
            written.append({"key": key, "source_key": f["key"], "operator": f["operator"],
                            "product": f["product"], "quarter": f["quarter"], "size": f["size"],
                            "md5": md5 or f["etag"]})

    log.info("[3/4] contrôles qualité")
    problems = [w["key"] for w in written if w["size"] < MIN_SIZE]
    if problems:
        raise ValueError(f"fichiers anormalement petits (< {MIN_SIZE >> 20} Mo) : {problems}")
    by_prod = {p: sorted(w["operator"] for w in written if w["product"] == p) for p in chosen}
    for p, ops in by_prod.items():
        log.info("    %-10s %d opérateur(s) : %s%s", p, len(ops), ", ".join(ops),
                 "" if operators or len(ops) >= 4 else "  ⚠ moins de 4 opérateurs")

    log.info("[4/4] écriture du manifeste")
    store.put_json(manifest_key, {
        "source": "arcep-couvertures-theoriques", "run_date": run_date.isoformat(), "pipeline_ts": ts,
        "endpoint": f"{ENDPOINT}/{ROOT_PREFIX}", "zone": ZONE, "projection": "EPSG:2154 (Lambert-93)",
        "format": "GeoPackage compressé 7z (non transformé)",
        "quarters": {p: fs[0]["quarter"] for p, fs in chosen.items()},
        "files": written, "operators_by_product": by_prod, "bytes": total, "files_reused": reused,
        "duration_s": round(time.monotonic() - t0, 1),
        "attribution": "Source : Arcep — Cartes de couverture théorique (Licence Ouverte Etalab 2.0)",
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    if not store.bucket:
        shutil.rmtree(store.root / ".tmp", ignore_errors=True)
    log.info("terminé en %s | %d fichiers (%d repris) | %.2f Go | %s", _fmt(time.monotonic() - t0),
             len(written), reused, total / 1e9, store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, fichiers=len(written), repris=reused, go=round(total / 1e9, 2),
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def show_list(products: list[str]) -> None:
    """Affiche les derniers trimestres et les fichiers disponibles, sans rien télécharger."""
    with requests.Session() as s:
        s.headers.update(UA)
        quarters = list_quarters(s)
        log.info("trimestres publiés : %d (du %s au %s)", len(quarters), quarters[-1], quarters[0])
        for q in quarters[:2]:
            files = list_files(s, q)
            log.info("%s : %d fichiers métropole", q, len(files))
            for f in files:
                mark = "*" if f["product"] in products else " "
                log.info("  %s %-48s %6d Mo", mark, f["name"], f["size"] >> 20)
        log.info("(* = produits ingérés par défaut)")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion ARCEP couverture mobile -> raw/arcep/couverture_mobile/")
    ap.add_argument("--list", action="store_true", help="liste trimestres et fichiers, ne télécharge rien")
    ap.add_argument("--products", nargs="+", default=DEFAULT_PRODUCTS, help="ex. 4G_data 2G3G_voix")
    ap.add_argument("--operators", nargs="+", help="codes des noms de fichiers : OF SFR0 FREE BOUY (défaut : tous)")
    ap.add_argument("--quarter", help="ex. 2026_T2 (défaut : le plus récent par produit)")
    ap.add_argument("--date", type=date.fromisoformat)
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    if a.list:
        show_list(a.products)
        return
    run(a.date, a.products, a.operators, a.quarter, a.force)


if __name__ == "__main__":
    main()
