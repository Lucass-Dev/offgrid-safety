#!/bin/bash
set -euo pipefail

# Airflow 3 (Simple Auth) : mot de passe fixe à chaque démarrage / nouvelle instance
PASSWORDS_FILE="${AIRFLOW_HOME:-/opt/airflow}/simple_auth_manager_passwords.json.generated"
echo '{"admin":"admin"}' > "${PASSWORDS_FILE}"

# Pool « spark » : une seule SparkSession à la fois (évite l'OOM JVM sur une machine 8 Go)
airflow db migrate >/dev/null
airflow pools set spark 1 "Une seule SparkSession a la fois" >/dev/null

exec airflow standalone
