#!/bin/bash
set -euo pipefail

# Airflow 3 (Simple Auth) : mot de passe fixe à chaque démarrage / nouvelle instance
PASSWORDS_FILE="${AIRFLOW_HOME:-/opt/airflow}/simple_auth_manager_passwords.json.generated"
echo '{"admin":"admin"}' > "${PASSWORDS_FILE}"

exec airflow standalone
