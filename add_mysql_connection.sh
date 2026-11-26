#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"

CONN_ID="goit_mysql_db_mariia_timofieieva"

read -rp  "MySQL host: " HOST
read -rp  "MySQL port [3306]: " PORT; PORT=${PORT:-3306}
read -rp  "MySQL login: " LOGIN
read -rsp "MySQL password: " PASSWORD; echo

docker compose exec -T \
  -e C_HOST="$HOST" -e C_PORT="$PORT" -e C_LOGIN="$LOGIN" -e C_PASSWORD="$PASSWORD" \
  airflow-scheduler bash -c "
    airflow connections delete '$CONN_ID' >/dev/null 2>&1 || true
    airflow connections add '$CONN_ID' --conn-type mysql \
      --conn-host \"\$C_HOST\" --conn-port \"\$C_PORT\" \
      --conn-login \"\$C_LOGIN\" --conn-password \"\$C_PASSWORD\" \
      --conn-extra '{\"client\": \"mysql-connector-python\"}'
    python -c \"
from airflow.providers.mysql.hooks.mysql import MySqlHook
n = MySqlHook(mysql_conn_id='$CONN_ID').get_first('SELECT COUNT(*) FROM olympic_dataset.athlete_event_results')[0]
print(f'OK: підключення працює, athlete_event_results = {n} рядків')
\"
  " 2>&1 | grep -vE "FutureWarning|auth_backends"
