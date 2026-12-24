"""
Monitoring du pipeline (bonus « Monitoring ») → Elasticsearch pipeline-metrics.

Dernière tâche du DAG (trigger_rule=all_done : tourne même si une tâche a échoué).
Elle collecte trois familles de métriques et les indexe (1 doc par mesure) :

    task   chaque tâche du run : état, durée, attente en file, nombre d'essais, étape
           (ingestion / stockage / format / combinaison / index / qualité)
           → API REST Airflow 3 (/api/v2, jeton via /auth/token)
    run    le run : durée totale, tâches ok / en échec / en retry, chemin le plus long
    infra  HDFS (NameNode JMX : datanodes vivants, espace utilisé, blocs manquants /
           sous-répliqués) et Elasticsearch (santé du cluster, docs et taille par index)

    _id = <run>:<kind>:<nom>  → relancer le même run écrase ses métriques (idempotent)

Dashboard Kibana : « Offgrid Safety — Monitoring du pipeline ».
"""
from __future__ import annotations

import json
import logging
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger("pipeline_metrics")

INDEX_NAME = "pipeline-metrics"
DAG_ID = "offgrid_safety_datalake"
STAGES = [
    ("ingestion_", "1-ingestion"),
    ("transfer_", "2-stockage HDFS"),
    ("format_", "3-formatage"),
    ("combine_", "4-combinaison"),
    ("ml_", "4-combinaison"),
    ("index_", "5-indexation"),
    ("export_", "5-indexation"),
    ("quality_", "6-qualité"),
    ("pipeline_", "7-monitoring"),
]


def bar(done: float, total: float, width: int = 20) -> str:
    frac = 0.0 if total <= 0 else max(0.0, min(1.0, done / total))
    n = int(round(frac * width))
    return f"[{'█' * n}{'░' * (width - n)}] {frac * 100:5.1f} %"


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


def stage_of(task_id: str) -> str:
    return next((s for p, s in STAGES if task_id.startswith(p)), "autre")


def _http(method: str, url: str, body=None, headers: dict | None = None, timeout: int = 30):
    data = None if body is None else json.dumps(body).encode()
    h = {"Accept": "application/json", "Content-Type": "application/json", **(headers or {})}
    with urllib.request.urlopen(urllib.request.Request(url, data=data, method=method, headers=h),
                                timeout=timeout) as r:
        raw = r.read().decode()
        return json.loads(raw) if raw else {}


def _dt(v: str | None) -> datetime | None:
    if not v:
        return None
    return datetime.fromisoformat(v.replace("Z", "+00:00"))


# ------------------------------------------------------------------ Airflow
class AirflowAPI:
    def __init__(self):
        self.base = os.getenv("AIRFLOW_API_URL", "http://localhost:8080").rstrip("/")
        self.user = os.getenv("AIRFLOW_API_USER", "admin")
        self.password = os.getenv("AIRFLOW_API_PASSWORD", "admin")
        tok = _http("POST", f"{self.base}/auth/token", {"username": self.user, "password": self.password})
        self.headers = {"Authorization": f"Bearer {tok['access_token']}"}

    def get(self, path: str, **params):
        q = f"?{urllib.parse.urlencode(params)}" if params else ""
        return _http("GET", f"{self.base}/api/v2{path}{q}", headers=self.headers)

    def find_run(self, run_id: str | None, logical_date: datetime | None) -> dict:
        if run_id:
            try:
                return self.get(f"/dags/{DAG_ID}/dagRuns/{urllib.parse.quote(run_id, safe='')}")
            except urllib.error.HTTPError as e:
                if e.code != 404:
                    raise
        runs = self.get(f"/dags/{DAG_ID}/dagRuns", limit=50, order_by="-logical_date").get("dag_runs", [])
        if logical_date:
            for r in runs:
                ld = _dt(r.get("logical_date"))
                if ld and abs((ld - logical_date).total_seconds()) < 1:   # ingest_ts arrondi à la seconde
                    return r
        if not runs:
            raise RuntimeError("monitoring : aucun run trouvé via l'API Airflow")
        return runs[0]

    def task_instances(self, run_id: str) -> list[dict]:
        path = f"/dags/{DAG_ID}/dagRuns/{urllib.parse.quote(run_id, safe='')}/taskInstances"
        return self.get(path, limit=200).get("task_instances", [])


def task_docs(run: dict, tis: list[dict], now: datetime) -> list[dict]:
    docs = []
    for ti in tis:
        if ti["task_id"].startswith("pipeline_"):   # cette tâche-ci, encore en cours : pas mesurable
            continue
        start, end, queued = _dt(ti.get("start_date")), _dt(ti.get("end_date")), _dt(ti.get("queued_when"))
        dur = ti.get("duration")
        if dur is None and start and end:          # tâche en cours (dont celle-ci) : pas de durée
            dur = (end - start).total_seconds()
        if not end:
            dur = None
        docs.append({
            "kind": "task", "name": ti["task_id"], "task_id": ti["task_id"], "stage": stage_of(ti["task_id"]),
            "state": ti.get("state") or "none", "try_number": ti.get("try_number"),
            "duration_s": round(dur, 1) if dur is not None else None,
            "queue_wait_s": round((start - queued).total_seconds(), 1) if start and queued else None,
            "start": ti.get("start_date"), "end": ti.get("end_date"),
            "@timestamp": ti.get("start_date") or run.get("logical_date"),
        })
    return docs


def run_doc(run: dict, tasks: list[dict], now: datetime) -> dict:
    start = _dt(run.get("start_date"))
    end = _dt(run.get("end_date"))
    starts = [_dt(t["start"]) for t in tasks if t["start"]]
    ends = [_dt(t["end"]) for t in tasks if t["end"]]
    by_state: dict[str, int] = {}
    for t in tasks:
        by_state[t["state"]] = by_state.get(t["state"], 0) + 1
    by_stage: dict[str, float] = {}
    for t in tasks:
        if t["duration_s"]:
            by_stage[t["stage"]] = by_stage.get(t["stage"], 0.0) + t["duration_s"]
    slowest = max((t for t in tasks if t["duration_s"] and not t["task_id"].startswith("pipeline_")),
                  key=lambda t: t["duration_s"], default=None)
    wall = ((max(ends) if ends else now) - min(starts)).total_seconds() if starts else None
    failed = by_state.get("failed", 0) + by_state.get("upstream_failed", 0)
    return {
        "kind": "run", "name": "dag_run", "state": run.get("state"),
        "run_type": run.get("run_type"),
        # durée réelle = 1re tâche démarrée → dernière tâche terminée (le start_date du run
        # est remis à zéro quand on « clear » des tâches, il sous-estime alors la durée)
        "duration_s": round(wall, 1) if wall is not None else None,
        "dagrun_api_duration_s": round(((end or now) - start).total_seconds(), 1) if start else None,
        "tasks_total": len(tasks), "tasks_success": by_state.get("success", 0),
        "tasks_failed": failed, "tasks_retry": sum(1 for t in tasks if (t["try_number"] or 1) > 1),
        "tasks_skipped": by_state.get("skipped", 0),
        "success_pct": round(100.0 * by_state.get("success", 0) / max(1, len(tasks)), 1),
        "slowest_task": slowest["task_id"] if slowest else None,
        "slowest_task_s": slowest["duration_s"] if slowest else None,
        **{f"stage_s_{k.split('-', 1)[0]}": round(v, 1) for k, v in by_stage.items()},
        "@timestamp": run.get("logical_date"),
    }


# ------------------------------------------------------------------ infrastructure
def hdfs_docs() -> list[dict]:
    nn = os.getenv("HDFS_NAMENODE_HTTP", "http://namenode:9870").rstrip("/")
    q = urllib.parse.quote("Hadoop:service=NameNode,name=FSNamesystemState")
    st = _http("GET", f"{nn}/jmx?qry={q}")["beans"][0]
    q2 = urllib.parse.quote("Hadoop:service=NameNode,name=FSNamesystem")
    fs = _http("GET", f"{nn}/jmx?qry={q2}")["beans"][0]
    used, total = st.get("CapacityUsed", 0), st.get("CapacityTotal", 0)
    return [{
        "kind": "infra", "name": "hdfs", "component": "hdfs",
        "hdfs_live_datanodes": st.get("NumLiveDataNodes"), "hdfs_dead_datanodes": st.get("NumDeadDataNodes"),
        "hdfs_used_gb": round(used / 1e9, 3), "hdfs_capacity_gb": round(total / 1e9, 1),
        "hdfs_used_pct": round(100.0 * used / total, 2) if total else None,
        "hdfs_files": st.get("FilesTotal"), "hdfs_blocks": st.get("BlocksTotal"),
        "hdfs_missing_blocks": fs.get("MissingBlocks"),
        "hdfs_under_replicated": fs.get("UnderReplicatedBlocks"),
        "state": "ok" if (st.get("NumDeadDataNodes", 0) == 0 and fs.get("MissingBlocks", 0) == 0) else "degraded",
    }]


def es_docs() -> list[dict]:
    es = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200").rstrip("/")
    h = _http("GET", f"{es}/_cluster/health")
    docs = [{
        "kind": "infra", "name": "elasticsearch", "component": "elasticsearch",
        "state": {"green": "ok", "yellow": "degraded"}.get(h.get("status"), "down"),
        "es_status": h.get("status"), "es_nodes": h.get("number_of_nodes"),
        "es_active_shards": h.get("active_shards"), "es_unassigned_shards": h.get("unassigned_shards"),
    }]
    idx = _http("GET", f"{es}/_cat/indices?format=json&bytes=b&h=index,docs.count,store.size,health")
    for i in idx:
        name = i["index"]
        if name.startswith("."):
            continue
        docs.append({
            "kind": "index", "name": name, "component": "elasticsearch", "index": name,
            "state": {"green": "ok", "yellow": "ok"}.get(i.get("health"), "degraded"),
            "es_docs": int(i.get("docs.count") or 0),
            "es_store_mb": round(int(i.get("store.size") or 0) / 1e6, 2),
        })
    return docs


# ------------------------------------------------------------------ Elasticsearch
PROPS = {
    "@timestamp": {"type": "date"}, "collected_at": {"type": "date"},
    "run": {"type": "keyword"}, "run_id": {"type": "keyword"}, "run_type": {"type": "keyword"},
    "kind": {"type": "keyword"}, "name": {"type": "keyword"}, "task_id": {"type": "keyword"},
    "stage": {"type": "keyword"}, "state": {"type": "keyword"}, "component": {"type": "keyword"},
    "index": {"type": "keyword"}, "slowest_task": {"type": "keyword"}, "es_status": {"type": "keyword"},
    "start": {"type": "date"}, "end": {"type": "date"},
}


def to_es(docs: list[tuple[str, dict]]) -> int:
    from indexing.es_client import bulk_index, ensure_data_view, es_url, http_json

    es = es_url()
    http_json("PUT", f"{es}/_index_template/{INDEX_NAME}", {
        "index_patterns": [f"{INDEX_NAME}*"], "priority": 300,
        "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                     "mappings": {"properties": PROPS, "dynamic_templates": [
                         {"nums": {"match_mapping_type": "long", "mapping": {"type": "double"}}}]}},
    })
    n = bulk_index(es, INDEX_NAME, docs)
    http_json("POST", f"{es}/{INDEX_NAME}/_refresh")
    ensure_data_view(title="Monitoring du pipeline", index_pattern=f"{INDEX_NAME}*",
                     data_view_id=INDEX_NAME, name="Monitoring du pipeline")
    return n


def run(ingest_ts: str, run_id: str | None = None, logical_date: datetime | None = None, index: bool = True) -> dict:
    t0 = time.time()
    now = datetime.now(timezone.utc)
    collected: list[dict] = []
    errors: list[str] = []

    api = AirflowAPI()
    dr = api.find_run(run_id, logical_date)
    tis = api.task_instances(dr["dag_run_id"])
    tasks = task_docs(dr, tis, now)
    run_summary = run_doc(dr, tasks, now)
    collected += tasks + [run_summary]
    log.info("[1/3] %s Airflow | %s", bar(0, 3, 10),
             kv(run=dr["dag_run_id"], taches=len(tasks), succes=run_summary["tasks_success"],
                echecs=run_summary["tasks_failed"], retries=run_summary["tasks_retry"],
                plus_lente=f"{run_summary['slowest_task']}({run_summary['slowest_task_s']}s)"))

    for i, (label, fn) in enumerate((("HDFS", hdfs_docs), ("Elasticsearch", es_docs)), start=2):
        try:
            d = fn()
            collected += d
            log.info("[%d/3] %s %s | %s", i, bar(i - 1, 3, 10), label,
                     kv(mesures=len(d), etat=d[0].get("state"),
                        **({"datanodes": d[0]["hdfs_live_datanodes"], "utilise_go": d[0]["hdfs_used_gb"],
                            "blocs_manquants": d[0]["hdfs_missing_blocks"]} if label == "HDFS" else
                           {"cluster": d[0]["es_status"], "index": len(d) - 1})))
        except Exception as exc:  # composant injoignable = mesure « down », pas de crash
            errors.append(f"{label}: {exc}")
            collected.append({"kind": "infra", "name": label.lower(), "component": label.lower(),
                              "state": "down", "error": str(exc)[:300]})
            log.warning("[%d/3] %s injoignable : %s", i, label, exc)

    run_iso = datetime.strptime(ingest_ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
    docs = []
    for d in collected:
        d.setdefault("@timestamp", run_iso)
        d.update({"run": ingest_ts, "run_id": dr["dag_run_id"], "collected_at": now.isoformat(timespec="seconds")})
        docs.append((f"{ingest_ts}:{d['kind']}:{d['name']}", d))
    n = to_es(docs) if index else 0
    log.info("bilan %s | %s", bar(1, 1), kv(source="monitoring", statut="ok" if not errors else "partiel",
                                            run=ingest_ts, mesures=len(docs), index=INDEX_NAME if index else "-",
                                            docs=n, run_duree=f"{run_summary['duration_s']}s",
                                            taches_echec=run_summary["tasks_failed"],
                                            duree=f"{time.time() - t0:.0f}s"))
    return {"run": ingest_ts, "run_id": dr["dag_run_id"], "metrics": len(docs), "docs_indexed": n,
            "tasks_failed": run_summary["tasks_failed"], "errors": errors}


def main() -> None:
    import argparse

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description="Métriques run / tâches / infra → ES pipeline-metrics")
    ap.add_argument("ingest_ts", help="timestamp pipeline (ex. 20261217T110433Z)")
    ap.add_argument("--run-id", help="dag_run_id Airflow (sinon : run de ce logical_date ou le plus récent)")
    ap.add_argument("--no-index", action="store_true")
    a = ap.parse_args()
    ld = datetime.strptime(a.ingest_ts, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    log.info("terminé : %s", run(a.ingest_ts, run_id=a.run_id, logical_date=ld, index=not a.no_index))


if __name__ == "__main__":
    main()
