"""
Ingestion ANFR — antennes de téléphonie mobile (France entière) -> couche raw du data lake.

Rôle : position réelle des antennes (opérateur, technologie, hauteur, statut) pour calculer
ensuite la distance à l'antenne la plus proche et la ligne de vue avec le relief IGN.

API (sans clé) : https://data.anfr.fr/d4c/api/records/2.0/
    search/ -> recherche paginée (JSON), filtrée par refine.generation=<2G|3G|4G|5G>
               (resource/ renvoie 404 ; "filters" et deux "refine" combinés renvoient 0 résultat :
                on filtre donc par technologie seulement et on garde tous les statuts)
Jeu "Données sur les réseaux mobiles", mis à jour chaque semaine, Licence Ouverte Etalab 2.0.

Écrit :
    raw/anfr/antennes/<timestamp_pipeline>/<generation>.jsonl.gz   (1 enregistrement brut par ligne, tous statuts)
    raw/anfr/antennes/<timestamp_pipeline>/_manifest.json

Script autonome. Stockage local : LOCAL_DATALAKE (défaut ./datalake). Le push HDFS est géré à part (transfer_hdfs).

Usage :
    python anfr_antennes.py --probe            # 1 petite requête : total, colonnes, exemples (à faire en 1er)
    python anfr_antennes.py                    # 2G, 3G, 4G, 5G, tous statuts
    python anfr_antennes.py --force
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
from datetime import date, datetime, timezone
from pathlib import Path

import requests

log = logging.getLogger("ingest_anfr")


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

BASE = "https://data.anfr.fr/d4c/api/records/2.0"
RESOURCE_ID = "88ef0887-6b0f-4d3f-8545-6d64c8f597da"
GENERATIONS = ["2G", "3G", "4G", "5G"]
REQUIRED_COLS = {"adm_lb_nom", "generation", "statut"}   # opérateur, technologie, statut
# Emprise France métropolitaine + Corse (contrôle de cohérence des coordonnées)
FR_BBOX = (-5.3, 41.2, 9.7, 51.2)
PAGE_SIZE = 5000               # réduit automatiquement si l'API plafonne plus bas
TIMEOUT_S = 120
MAX_RETRIES = 4
REUSE_MAX_DAYS = 14             # ANFR en panne : âge maximal du dernier relevé réutilisable (source hebdomadaire)
LAYER, API, ENTITY = "raw", "anfr", "antennes"
TS_RE = re.compile(r"^\d{8}T\d{6}Z$")      # convention de l'équipe : raw/<api>/<entité>/<timestamp>/
UA = {"User-Agent": "offgrid-safety-datalake (ISEP student project)"}

def pipeline_timestamp(pipeline_ts: str | None = None) -> str:
    """Dossier du run : timestamp de déclenchement fourni par Airflow (ex. 20261216T053000Z), sinon maintenant."""
    ts = pipeline_ts or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    if not TS_RE.match(ts):
        raise ValueError(f"pipeline_ts invalide {ts!r} (attendu AAAAMMJJTHHMMSSZ)")
    return ts



# --------------------------------------------------------------------------- stockage
class Storage:
    def __init__(self) -> None:
        self.bucket = os.getenv("S3_BUCKET")
        if self.bucket:
            import boto3
            self.s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "eu-west-3"))
        else:
            self.root = Path(os.getenv("LOCAL_DATALAKE", "datalake"))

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

    def put_bytes(self, key: str, body: bytes, content_type: str) -> int:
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
        return self.put_bytes(key, json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8"), "application/json")

    def delete_prefix(self, prefix: str) -> None:
        if self.bucket:
            for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix + "/"):
                objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
                if objs:
                    self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": objs})
        else:
            shutil.rmtree(self.root / prefix, ignore_errors=True)

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}" if self.bucket else str(self.root / key)


# --------------------------------------------------------------------------- HTTP
def get(s: requests.Session, url: str, params: dict) -> requests.Response:
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = s.get(url, params=params, timeout=TIMEOUT_S)
        except requests.RequestException as e:
            err = f"réseau : {e}"
        else:
            if r.status_code == 200:
                try:
                    body = r.json()
                except ValueError:
                    body = None
                if isinstance(body, dict) and body.get("result", body):
                    return r
                err = "réponse vide ou illisible"
            elif r.status_code not in (429, 500, 502, 503, 504):
                raise RuntimeError(f"ANFR {r.status_code} sur {r.url[:200]} : {r.text[:300]}")
            else:
                err = f"HTTP {r.status_code}"
        wait = 5 * attempt
        log.warning("tentative %d/%d échouée (%s), nouvel essai dans %ds", attempt, MAX_RETRIES, err, wait)
        time.sleep(wait)
    raise RuntimeError(f"ANFR : échec après {MAX_RETRIES} tentatives")


# --------------------------------------------------------------------------- contrôles
def parse_coords(row: dict) -> tuple[float, float] | None:
    """Les coordonnées sont dans 'coordonnees' ou 'coord' ("lat, lon" ou "lat,lon")."""
    for k in ("coordonnees", "coord", "Coordonnées"):
        v = (row.get(k) or "").strip().strip("[]")
        if v:
            parts = [p.strip() for p in v.replace(";", ",").split(",")]
            if len(parts) >= 2:
                try:
                    return float(parts[0]), float(parts[1])
                except ValueError:
                    return None
    return None


def check_records(records: list[dict], label: str, expect: dict) -> dict:
    """Vérifie les enregistrements reçus et renvoie des statistiques. Lève une erreur si inutilisable."""
    if not records:
        raise ValueError(f"{label} : aucun enregistrement")
    cols = set().union(*(r.keys() for r in records[:50]))
    missing = REQUIRED_COLS - cols
    if missing:
        raise ValueError(f"{label} : colonnes absentes {sorted(missing)} (reçu : {sorted(cols)})")
    n_coord = n_in_fr = off_filter = 0
    operators: dict[str, int] = {}
    statuses: dict[str, int] = {}
    supports: set = set()
    for row in records:
        if any(str(row.get(k) or "").strip() != v for k, v in expect.items()):
            off_filter += 1
        op = row.get("adm_lb_nom") or "?"
        operators[op] = operators.get(op, 0) + 1
        st = row.get("statut") or "?"
        statuses[st] = statuses.get(st, 0) + 1
        if row.get("sup_id") is not None:
            supports.add(row["sup_id"])
        c = parse_coords(row)
        if c:
            n_coord += 1
            lat, lon = c
            if FR_BBOX[1] <= lat <= FR_BBOX[3] and FR_BBOX[0] <= lon <= FR_BBOX[2]:
                n_in_fr += 1
    n = len(records)
    if off_filter:
        raise ValueError(f"{label} : {off_filter}/{n} lignes ne respectent pas le filtre {expect}")
    return {
        "rows": n,
        "distinct_supports": len(supports),
        "with_coords_pct": round(100 * n_coord / n, 1),
        "coords_in_metropole_pct": round(100 * n_in_fr / max(1, n_coord), 1),
        "by_operator": dict(sorted(operators.items(), key=lambda kv: -kv[1])),
        "by_status": dict(sorted(statuses.items(), key=lambda kv: -kv[1])),
        "columns": sorted(cols),
    }




def fetch_all(s: requests.Session, generation: str, label: str) -> list[dict]:
    """Toutes les lignes d'une technologie, page par page, avec progression."""
    records: list[dict] = []
    page, total, prog, n_req = PAGE_SIZE, None, None, 0
    while total is None or len(records) < total:
        r = get(s, f"{BASE}/search/", {"resource_id": RESOURCE_ID, "refine.generation": generation,
                                        "limit": page, "offset": len(records)})
        n_req += 1
        res = r.json()
        res = res.get("result", res)
        if total is None:
            total = int(res.get("total") or 0)
            log.info("%s : %s enregistrements à récupérer (pages de %d)", label,
                     f"{total:,}".replace(",", " "), page)
            if total == 0:
                return []
            prog = Progress(f"    {label}", total, "lignes", every_s=5.0)
        batch = res.get("records", [])
        if not batch:
            raise RuntimeError(f"{label} : page vide à l'offset {len(records)}/{total}")
        if len(batch) < page and len(records) + len(batch) < total:
            page = len(batch)                    # l'API plafonne : on s'aligne sur sa taille de page
            log.info("%s : taille de page plafonnée à %d", label, page)
        records += batch
        prog.update(len(batch), f"{n_req} requêtes", force=len(records) >= total)
    return records


# --------------------------------------------------------------------------- probe
def probe() -> None:
    """Une petite requête pour vérifier l'API et le format réel des champs."""
    with requests.Session() as s:
        s.headers.update(UA)
        r = get(s, f"{BASE}/search/", {"resource_id": RESOURCE_ID, "limit": 3})
        data = r.json()
        res = data.get("result", data)
        print("Total d'enregistrements :", res.get("total"))
        print("Colonnes :", [f.get("id") for f in res.get("fields", [])])
        for rec in res.get("records", [])[:3]:
            print({k: rec.get(k) for k in ("adm_lb_nom", "generation", "emr_lb_systeme", "statut",
                                            "sta_nm_dpt", "code_insee", "coordonnees", "coord",
                                            "sup_nm_haut", "date_maj")})


# --------------------------------------------------------------------------- run
def last_snapshot(store: Storage, ts: str) -> tuple[str, float] | None:
    """Dernier relevé ANFR complet avant ce run : (dossier, âge en jours). Stockage local seulement."""
    base = f"{LAYER}/{API}/{ENTITY}"
    if store.bucket or not (store.root / base).is_dir():
        return None
    done = sorted(p.name for p in (store.root / base).iterdir()
                  if TS_RE.match(p.name) and p.name < ts and store.exists(f"{base}/{p.name}/_manifest.json"))
    if not done:
        return None
    fmt = "%Y%m%dT%H%M%SZ"
    return done[-1], (datetime.strptime(ts, fmt) - datetime.strptime(done[-1], fmt)).total_seconds() / 86400


def run(run_date: date | None = None, force: bool = False, pipeline_ts: str | None = None) -> str:
    """Télécharge le relevé ANFR ; si le serveur est en panne, reprend le dernier relevé complet récent.
    L'ANFR publie une fois par semaine : quelques jours d'écart ne changent presque rien aux zones blanches.
    Le rapport qualité signale l'âge réel du relevé utilisé (contrôle fraicheur_partition_jours)."""
    try:
        return download(run_date, force, pipeline_ts)
    except Exception as exc:
        ts, store = pipeline_timestamp(pipeline_ts), Storage()
        prev = last_snapshot(store, ts)
        if prev is None or prev[1] > REUSE_MAX_DAYS:
            raise
        base = f"{LAYER}/{API}/{ENTITY}"
        store.delete_prefix(f"{base}/{ts}")            # fichiers partiels de cet essai
        log.warning("ANFR indisponible (%s) : reprise du relevé %s (%.1f jours)", exc, *prev)
        return store.uri(f"{base}/{prev[0]}/_manifest.json")


def download(run_date: date | None = None, force: bool = False, pipeline_ts: str | None = None) -> str:
    ts = pipeline_timestamp(pipeline_ts)
    run_date = run_date or datetime.strptime(ts[:8], "%Y%m%d").date()
    store = Storage()
    prefix = f"{LAYER}/{API}/{ENTITY}/{ts}"
    manifest_key = f"{prefix}/_manifest.json"

    if store.exists(manifest_key) and not force:
        log.info("déjà ingéré (%s) : rien à faire", store.uri(manifest_key))
        return store.uri(manifest_key)
    if force:
        store.delete_prefix(prefix)

    files, quality, columns, t0 = [], {}, [], time.monotonic()
    with requests.Session() as s:
        s.headers.update(UA)
        for i, gen in enumerate(GENERATIONS, 1):
            log.info("[%d/%d] technologie %s", i, len(GENERATIONS), gen)
            records = fetch_all(s, gen, gen)
            if not records:
                log.info("%s : aucune antenne, ignoré", gen)
                continue
            log.info("    %s : contrôles qualité et écriture…", gen)
            stats = check_records(records, gen, {"generation": gen})
            key = f"{prefix}/{gen}.jsonl.gz"
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in records).encode("utf-8")
            size = store.put_bytes(key, body, "application/x-ndjson")
            files.append(key)
            quality[gen] = {k: v for k, v in stats.items() if k != "columns"}
            columns = stats["columns"]
            active = sum(v for k, v in stats["by_status"].items() if k in ("En service", "Techniquement opérationnel"))
            log.info("    %s : %d lignes | %d supports | actives %d | coords %.1f %% | %.1f Mo -> %s",
                     gen, stats["rows"], stats["distinct_supports"], active,
                     stats["with_coords_pct"], size / 1e6, store.uri(key))

    if not files:
        raise RuntimeError("aucun fichier récupéré : lancer --probe pour vérifier l'API")
    total = sum(q["rows"] for q in quality.values())
    store.put_json(manifest_key, {
        "source": "anfr-reseaux-mobiles",
        "run_date": run_date.isoformat(),
        "pipeline_ts": ts,
        "endpoint": f"{BASE}/search/",
        "resource_id": RESOURCE_ID,
        "filters": {"refine.generation": GENERATIONS},
        "files": files,
        "columns": columns,
        "quality": {"total_rows": total, "by_generation": quality},
        "attribution": "Source : ANFR — Données sur les réseaux mobiles (Licence Ouverte Etalab 2.0)",
        "duration_s": round(time.monotonic() - t0, 1),
        "completed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    log.info("terminé en %.0f s | %d lignes | %d fichiers | %s",
             time.monotonic() - t0, total, len(files), store.uri(manifest_key))
    log.info("bilan %s | %s", bar(1, 1), kv(source=API, statut="ok", run=ts, lignes=total, fichiers=len(files),
                                             duree=fmt_s(time.monotonic() - t0), manifeste=store.uri(manifest_key)))
    return store.uri(manifest_key)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Ingestion ANFR antennes mobiles -> raw")
    ap.add_argument("--probe", action="store_true", help="tester l'API (1 petite requête) sans rien écrire")
    ap.add_argument("--date", type=date.fromisoformat)
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    if a.probe:
        probe()
    else:
        run(a.date, a.force)


if __name__ == "__main__":
    main()
