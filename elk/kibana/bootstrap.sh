#!/usr/bin/env bash
# Bootstrap Kibana au démarrage Docker : data views + dashboards Offgrid Safety.
# Appelé par le service compose « kibana-init ».
set -euo pipefail

KBN="${KIBANA_URL:-http://kibana:5601}"
DIR="$(cd "$(dirname "$0")" && pwd)"

echo "==> Attente Kibana (${KBN})…"
ready=0
for i in $(seq 1 90); do
  if python3 -c "
import urllib.request, json, sys
try:
    with urllib.request.urlopen('${KBN}/api/status', timeout=5) as r:
        s = json.loads(r.read().decode())
    # available | degraded | unavailable
    overall = (s.get('status') or {}).get('overall') or {}
    level = overall.get('level') or ''
    sys.exit(0 if level in ('available', 'degraded') else 1)
except Exception:
    sys.exit(1)
" 2>/dev/null; then
    echo "Kibana prêt (essai ${i})"
    ready=1
    break
  fi
  sleep 3
done

if [ "$ready" != "1" ]; then
  echo "ERREUR : Kibana indisponible après ~4 min" >&2
  exit 1
fi

# Laisse Kibana finir d'enregistrer les plugins (évite 503 au 1er POST)
sleep 5

run_retry() {
  local name="$1"
  shift
  local n=1
  until "$@"; do
    n=$((n + 1))
    if [ "$n" -gt 4 ]; then
      echo "ERREUR : ${name} a échoué" >&2
      return 1
    fi
    echo "… retry ${name} (${n}/4) dans 12 s"
    sleep 12
  done
}

echo "==> Dashboard usage IGN"
run_retry usage python3 "${DIR}/create_usage_dashboard.py"

echo "==> Dashboard Beacon (zones blanches)"
run_retry beacon python3 "${DIR}/create_beacon_dashboard.py"

echo "==> Dashboard qualité des données"
run_retry quality python3 "${DIR}/create_quality_dashboard.py"

echo "==> Dashboard monitoring du pipeline"
run_retry monitoring python3 "${DIR}/create_monitoring_dashboard.py"

echo "==> Dashboard satellites temps réel (Kafka)"
run_retry live python3 "${DIR}/create_live_dashboard.py"

echo "==> Dashboard ML couverture opérateurs"
run_retry ml python3 "${DIR}/create_ml_dashboard.py"

echo "==> Dashboard Alertes du pipeline"
run_retry alerts python3 "${DIR}/create_alerts_dashboard.py"

echo "==> Dashboards par API"
run_retry apis python3 "${DIR}/create_all_api_dashboards.py"

echo "==> Bootstrap Kibana terminé"
