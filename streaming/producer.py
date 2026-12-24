"""
Producteur temps réel (bonus « Kafka ») : positions des satellites d'urgence toutes les 30 s.

    orbites CelesTrak (raw HDFS, dernière ingestion du DAG)
        → propagation SGP4 (Skyfield) de chaque satellite à l'instant présent
        → topic Kafka « sat-positions » (1 message JSON par satellite, clé = numéro NORAD)

Champs : norad, name, group, orbit, lat, lon, alt_km, elev_france_deg (vu du centre de la France),
visible_france (au-dessus du masque : 10° LEO, 5° GEO), tle_age_h, @timestamp.

Les orbites sont relues dans HDFS toutes les heures (le DAG les rafraîchit une fois par jour).
Tant que le DAG n'a rien ingéré (stack neuve), le producteur attend et réessaie.
Mêmes exclusions que Beacon : corps de fusée (R/B), débris (DEB), orbites incohérentes.
"""
from __future__ import annotations

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import requests

log = logging.getLogger("sat_producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "sat-positions")
PERIOD_S = float(os.getenv("STREAM_PERIOD_S", "30"))
TLE_REFRESH_S = float(os.getenv("TLE_REFRESH_S", "3600"))
NN = os.getenv("HDFS_NAMENODE_HTTP", "http://namenode:9870").rstrip("/")
HDFS_USER = os.getenv("HDFS_USER", "root")
HDFS_BASE = os.getenv("HDFS_BASE", "/datalake").rstrip("/")
GROUPS = {"globalstar": "LEO", "iridium-NEXT": "LEO", "inmarsat": "GEO", "alphasat": "GEO"}
MEAN_MOTION_OK = {"LEO": (11.0, 16.5), "GEO": (0.9, 1.1)}
MASK_DEG = {"LEO": 10.0, "GEO": 5.0}
FRANCE_CENTER = (46.6, 2.4)          # lat, lon : observateur de référence pour « visible »

RUNNING = True


def kv(**fields) -> str:
    return " ".join(f'{k}="{v}"' if " " in str(v) else f"{k}={v}" for k, v in fields.items())


# ------------------------------------------------------------------ orbites depuis HDFS
def webhdfs(path: str, op: str, **params):
    return requests.get(f"{NN}/webhdfs/v1{path}", params={"op": op, "user.name": HDFS_USER, **params},
                        timeout=60, allow_redirects=True)


def load_omm() -> tuple[str, list[dict]]:
    r = webhdfs(f"{HDFS_BASE}/raw/celestrak/orbites", "LISTSTATUS")
    r.raise_for_status()
    runs = sorted(s["pathSuffix"] for s in r.json()["FileStatuses"]["FileStatus"] if s["type"] == "DIRECTORY")
    for run in reversed(runs):
        out = []
        for group, orbit in GROUPS.items():
            f = webhdfs(f"{HDFS_BASE}/raw/celestrak/orbites/{run}/{group}.json", "OPEN")
            if f.status_code != 200:
                continue
            for o in f.json():
                out.append({**o, "_group": group, "_orbit": orbit})
        if out:
            return run, out
    raise FileNotFoundError("aucune orbite CelesTrak dans HDFS (le DAG n'a pas encore tourné)")


# Orbite de service (révolutions / jour). Les satellites en montée d'orbite, en réserve ou retirés volent
# à une autre altitude : ils ne sont pas comptés comme joignables.
SERVICE_MM = {"GLOBALSTAR": 12.6227, "IRIDIUM": 14.3422}
SERVICE_TOL = 0.01


def in_service_orbit(name: str, mean_motion) -> bool:
    for prefix, nominal in SERVICE_MM.items():
        if name.upper().startswith(prefix):
            return abs(float(mean_motion) - nominal) < SERVICE_TOL
    return True                      # Inmarsat, Alphasat : règle GEO inchangée


def usable(o: dict) -> bool:
    name = str(o.get("OBJECT_NAME", "")).upper()
    # Inmarsat 5 / GX (bande Ka) : internet à haut débit, pas de messagerie d'urgence
    if name.startswith(("INMARSAT 5-", "INMARSAT GX")):
        return False
    if " R/B" in name or " DEB" in name or "(DEB" in name:
        return False
    lo, hi = MEAN_MOTION_OK[o["_orbit"]]
    try:
        return lo <= float(o["MEAN_MOTION"]) <= hi and in_service_orbit(name, o["MEAN_MOTION"])
    except (KeyError, TypeError, ValueError):
        return False


def build_satellites(omm: list[dict], ts):
    from skyfield.api import EarthSatellite

    sats = []
    for o in omm:
        if not usable(o):
            continue
        if "." not in str(o.get("EPOCH", "")):      # Skyfield exige les fractions de seconde
            o = {**o, "EPOCH": f"{o.get('EPOCH')}.000000"}
        try:
            s = EarthSatellite.from_omm(ts, o)
        except Exception as exc:
            log.warning("orbite ignorée %s : %s", o.get("OBJECT_NAME"), exc)
            continue
        epoch = datetime.fromisoformat(str(o["EPOCH"]).replace("Z", "")).replace(tzinfo=timezone.utc)
        sats.append((s, o, epoch))
    return sats


# ------------------------------------------------------------------ positions
def positions(sats, ts, observer, now: datetime | None = None) -> list[dict]:
    from skyfield.api import wgs84

    now = now or datetime.now(timezone.utc)
    t = ts.from_datetime(now)
    msgs = []
    for s, o, epoch in sats:
        geo = s.at(t)
        sub = wgs84.subpoint_of(geo)
        alt = wgs84.height_of(geo).km
        el, _, _ = (s - observer).at(t).altaz()
        orbit = o["_orbit"]
        msgs.append({
            "@timestamp": now.isoformat(timespec="seconds"),
            "norad": int(o["NORAD_CAT_ID"]), "name": o["OBJECT_NAME"], "group": o["_group"], "orbit": orbit,
            "lat": round(float(sub.latitude.degrees), 4), "lon": round(float(sub.longitude.degrees), 4),
            "alt_km": round(float(alt), 1),
            "elev_france_deg": round(float(el.degrees), 2),
            "visible_france": bool(float(el.degrees) >= MASK_DEG[orbit]),
            "tle_age_h": round((now - epoch).total_seconds() / 3600, 1),
        })
    return msgs


# ------------------------------------------------------------------ boucle
def connect_producer():
    from kafka import KafkaProducer

    while RUNNING:
        try:
            return KafkaProducer(bootstrap_servers=BOOTSTRAP, acks="all", linger_ms=50,
                                 key_serializer=lambda k: str(k).encode(),
                                 value_serializer=lambda v: json.dumps(v).encode())
        except Exception as exc:
            log.info("Kafka pas encore prêt (%s) : nouvel essai dans 5 s", exc)
            time.sleep(5)


def main() -> None:
    from skyfield.api import load, wgs84

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, lambda *_: globals().__setitem__("RUNNING", False))
    ts = load.timescale(builtin=True)
    observer = wgs84.latlon(*FRANCE_CENTER)
    producer = connect_producer()
    sats, run, loaded_at, cycle = [], None, 0.0, 0

    while RUNNING:
        t0 = time.time()
        if not sats or t0 - loaded_at > TLE_REFRESH_S:
            try:
                run, omm = load_omm()
                sats = build_satellites(omm, ts)
                loaded_at = t0
                log.info("orbites chargées | %s", kv(run=run, objets=len(omm), satellites=len(sats)))
            except Exception as exc:
                log.info("orbites indisponibles (%s) : nouvel essai dans 60 s", exc)
                time.sleep(60)
                continue

        msgs = positions(sats, ts, observer)
        for m in msgs:
            producer.send(TOPIC, key=m["norad"], value=m)
        producer.flush()
        cycle += 1
        vis = [m for m in msgs if m["visible_france"]]
        log.info("cycle %d | %s", cycle, kv(topic=TOPIC, envoyes=len(msgs), visibles_france=len(vis),
                                            leo=sum(m["orbit"] == "LEO" for m in vis),
                                            geo=sum(m["orbit"] == "GEO" for m in vis),
                                            orbites=run, duree=f"{time.time() - t0:.2f}s"))
        time.sleep(max(0.0, PERIOD_S - (time.time() - t0)))
    producer.close()


if __name__ == "__main__":
    main()
