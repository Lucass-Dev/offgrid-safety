"""
Consommateur temps réel : topic Kafka « sat-positions » → Elasticsearch « sat-live ».

    - groupe de consommateurs « sat-live-es », lecture par lots (≤ 5 s)
    - écriture bulk ES, puis commit des offsets Kafka (au moins une fois)
      ; _id = <norad>:<horodatage> → un message rejoué écrase le même document (idempotent)
    - purge des positions de plus de SAT_LIVE_RETENTION_H heures toutes les 10 min
"""
from __future__ import annotations

import json
import logging
import os
import signal
import time

import requests

log = logging.getLogger("sat_consumer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sat-positions")
ES = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200").rstrip("/")
INDEX = os.getenv("SAT_LIVE_INDEX", "sat-live")
RETENTION_H = float(os.getenv("SAT_LIVE_RETENTION_H", "6"))
RUNNING = True

PROPS = {
    "@timestamp": {"type": "date"}, "norad": {"type": "keyword"}, "name": {"type": "keyword"},
    "group": {"type": "keyword"}, "orbit": {"type": "keyword"}, "location": {"type": "geo_point"},
    "lat": {"type": "double"}, "lon": {"type": "double"}, "alt_km": {"type": "double"},
    "elev_france_deg": {"type": "double"}, "visible_france": {"type": "boolean"},
    "tle_age_h": {"type": "double"}, "kafka_partition": {"type": "integer"},
    "kafka_offset": {"type": "long"}, "lag_s": {"type": "double"},
}


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


def ensure_index() -> None:
    while RUNNING:
        try:
            requests.put(f"{ES}/_index_template/{INDEX}", timeout=30, json={
                "index_patterns": [f"{INDEX}*"], "priority": 300,
                "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                             "mappings": {"properties": PROPS}},
            }).raise_for_status()
            return
        except Exception as exc:
            log.info("Elasticsearch pas encore prêt (%s) : nouvel essai dans 5 s", exc)
            time.sleep(5)


def to_doc(msg) -> tuple[str, dict]:
    v = dict(msg.value)
    v["location"] = {"lat": v["lat"], "lon": v["lon"]}
    v["norad"] = str(v["norad"])
    v["kafka_partition"], v["kafka_offset"] = msg.partition, msg.offset
    v["lag_s"] = round(time.time() - msg.timestamp / 1000.0, 2) if msg.timestamp else None
    return f"{v['norad']}:{v['@timestamp']}", v


def bulk(docs: list[tuple[str, dict]]) -> int:
    body = "".join(json.dumps({"index": {"_index": INDEX, "_id": i}}) + "\n" + json.dumps(d) + "\n"
                   for i, d in docs)
    r = requests.post(f"{ES}/_bulk", data=body.encode(), timeout=60,
                      headers={"Content-Type": "application/x-ndjson"})
    r.raise_for_status()
    res = r.json()
    if res.get("errors"):
        err = next((it["index"]["error"] for it in res["items"] if it["index"].get("error")), None)
        raise RuntimeError(f"bulk ES : {err}")
    return len(docs)


def purge() -> int:
    r = requests.post(f"{ES}/{INDEX}/_delete_by_query?conflicts=proceed", timeout=120,
                      json={"query": {"range": {"@timestamp": {"lt": f"now-{int(RETENTION_H * 60)}m"}}}})
    return r.json().get("deleted", 0) if r.ok else 0


def connect_consumer():
    from kafka import KafkaConsumer

    while RUNNING:
        try:
            return KafkaConsumer(TOPIC, bootstrap_servers=BOOTSTRAP, group_id="sat-live-es",
                                 auto_offset_reset="latest", enable_auto_commit=False,
                                 value_deserializer=lambda b: json.loads(b.decode()))
        except Exception as exc:
            log.info("Kafka pas encore prêt (%s) : nouvel essai dans 5 s", exc)
            time.sleep(5)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__("RUNNING", False))
    ensure_index()
    consumer = connect_consumer()
    total, last_purge = 0, time.time()
    while RUNNING:
        batch = consumer.poll(timeout_ms=5000, max_records=2000)
        msgs = [m for part in batch.values() for m in part]
        if msgs:
            docs = [to_doc(m) for m in msgs]
            n = bulk(docs)
            consumer.commit()
            total += n
            lags = [d["lag_s"] for _, d in docs if d["lag_s"] is not None]
            log.info("lot | %s", kv(topic=TOPIC, messages=n, total=total, index=INDEX,
                                    visibles_france=sum(d["visible_france"] for _, d in docs),
                                    latence_max=f"{max(lags):.1f}s" if lags else "-"))
        if time.time() - last_purge > 600:
            log.info("purge | %s", kv(supprimes=purge(), retention_h=RETENTION_H))
            last_purge = time.time()
    consumer.close()


if __name__ == "__main__":
    main()
