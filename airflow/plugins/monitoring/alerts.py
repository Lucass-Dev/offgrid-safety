"""
Alerting Airflow — chaque échec ou relance de tâche, et chaque run en échec, devient une alerte :
    1. ligne ERROR / WARNING dans les logs Airflow (toujours) ;
    2. document dans l'index Elasticsearch « pipeline-alerts » (dashboard Kibana « Alertes du pipeline ») ;
    3. message sur un webhook si ALERT_WEBHOOK_URL est défini dans .env (Slack, Discord, Mattermost…).

Branché dans le DAG :
    default_args : on_failure_callback=task_failed (plus aucune relance → échec définitif)
                   on_retry_callback=task_retry    (échec suivi d'une relance automatique)
    @dag         : on_failure_callback=run_failed  (le run entier finit en échec)

Un callback ne doit JAMAIS faire échouer quoi que ce soit : toute erreur d'envoi est seulement journalisée.
Idempotent : _id = run_id:task_id:tentative:type → rejouer le callback ne crée pas de doublon.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timezone

log = logging.getLogger("pipeline_alerts")

INDEX = "pipeline-alerts"
KW, DATE, INT, TXT = {"type": "keyword"}, {"type": "date"}, {"type": "integer"}, {"type": "text"}
MAPPING = {
    "@timestamp": DATE, "type": KW, "severity": KW, "dag_id": KW, "task_id": KW, "run_id": KW,
    "run_type": KW, "try_number": INT, "max_tries": INT, "error_class": KW, "error": TXT,
    "message": TXT, "log_url": KW, "hostname": KW, "run_after": DATE,
}
_template_ok = False


def _iso(dt) -> str | None:
    try:
        return dt.astimezone(timezone.utc).isoformat() if dt else None
    except Exception:
        return None


def build_alert(context: dict, kind: str) -> dict:
    """Document d'alerte à partir du contexte Airflow (tâche ou run)."""
    ti = context.get("ti") or context.get("task_instance")
    dr = context.get("dag_run")
    exc = context.get("exception")
    reason = context.get("reason")
    task_id = getattr(ti, "task_id", None)
    try_number = getattr(ti, "try_number", None)
    max_tries = getattr(ti, "max_tries", None)
    dag_id = getattr(ti, "dag_id", None) or getattr(dr, "dag_id", None)
    run_id = getattr(ti, "run_id", None) or getattr(dr, "run_id", None)
    severity = {"echec": "critique", "run_en_echec": "critique", "relance": "avertissement"}[kind]
    if kind == "relance":
        msg = f"{task_id} a échoué (tentative {try_number}) : relance automatique prévue"
    elif kind == "echec":
        msg = f"{task_id} a échoué définitivement après {try_number} tentative(s)"
    else:
        msg = f"le run {run_id} s'est terminé en échec" + (f" ({reason})" if reason else "")
    return {
        "@timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "type": kind, "severity": severity, "dag_id": dag_id, "task_id": task_id or "(run)", "run_id": run_id,
        "run_type": str(getattr(dr, "run_type", "") or "").split(".")[-1].lower() or None,
        "try_number": try_number, "max_tries": max_tries,
        "error_class": type(exc).__name__ if exc else None,
        "error": (str(exc) or repr(exc))[:2000] if exc else (str(reason)[:2000] if reason else None),
        "message": msg, "log_url": getattr(ti, "log_url", None), "hostname": getattr(ti, "hostname", None),
        "run_after": _iso(getattr(dr, "run_after", None) or getattr(dr, "logical_date", None)),
    }


def _es_index(doc: dict) -> None:
    global _template_ok
    from indexing.es_client import es_url, http_json

    es = es_url()
    if not _template_ok:
        http_json("PUT", f"{es}/_index_template/{INDEX}", {
            "index_patterns": [f"{INDEX}*"], "priority": 300,
            "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                         "mappings": {"properties": MAPPING}}})
        _template_ok = True
    doc_id = f"{doc['run_id']}:{doc['task_id']}:{doc['try_number']}:{doc['type']}".replace("/", "_")
    http_json("PUT", f"{es}/{INDEX}/_doc/{urllib.request.quote(doc_id, safe='')}?refresh=true", doc)


def _webhook(doc: dict) -> None:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return
    icon = "🔴" if doc["severity"] == "critique" else "🟠"
    err = doc.get("error")
    detail = f"\n{doc['error_class']}: {err[:300]}" if err and doc.get("error_class") else (f"\n{err[:300]}" if err else "")
    text = f"{icon} Beacon · {doc['message']}{detail}"
    body = json.dumps({"text": text, "content": text}).encode("utf-8")      # Slack / Mattermost / Discord
    req = urllib.request.Request(url, data=body, method="POST", headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=10).read()


def send(context: dict, kind: str) -> dict | None:
    try:
        doc = build_alert(context, kind)
    except Exception as exc:                      # jamais d'exception depuis un callback
        log.error("alerte non construite : %s", exc)
        return None
    (log.warning if doc["severity"] == "avertissement" else log.error)(
        "ALERTE %s | %s", doc["severity"].upper(), doc["message"])
    for name, fn in (("elasticsearch", _es_index), ("webhook", _webhook)):
        try:
            fn(doc)
        except Exception as exc:
            log.error("alerte non envoyée vers %s : %s", name, exc)
    return doc


def task_failed(context: dict) -> None:
    send(context, "echec")


def task_retry(context: dict) -> None:
    send(context, "relance")


def run_failed(context: dict) -> None:
    send(context, "run_en_echec")


def main() -> None:
    """Test sans casser le DAG : python -m monitoring.alerts → 1 fausse alerte dans pipeline-alerts."""
    from types import SimpleNamespace

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    now = datetime.now(timezone.utc)
    ti = SimpleNamespace(task_id="test_alerting", dag_id="offgrid_safety_datalake", try_number=3, max_tries=2,
                         run_id=f"test__{now:%Y%m%dT%H%M%S}", log_url=None, hostname="test")
    dr = SimpleNamespace(dag_id=ti.dag_id, run_id=ti.run_id, run_type="manual", run_after=now)
    doc = send({"ti": ti, "dag_run": dr, "exception": RuntimeError("alerte de test (volontaire)")}, "echec")
    print(json.dumps(doc, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
