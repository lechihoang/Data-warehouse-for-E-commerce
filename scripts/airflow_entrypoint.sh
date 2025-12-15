#!/bin/bash

if [[ -z "${AIRFLOW_UID}" ]]; then
  export AIRFLOW_UID=$(id -u)
fi
mkdir -p /opt/airflow/{logs,dags,plugins,scripts,spark_jobs,data}
chown -R "${AIRFLOW_UID}:0" /opt/airflow/

/entrypoint airflow db migrate && \
python -c "
from airflow.settings import engine
from sqlalchemy import text
with engine.begin() as conn:
    conn.execute(text('ALTER TABLE session ALTER COLUMN expiry TYPE timestamp without time zone;'))
" && \
airflow users create \
  --username admin \
  --firstname admin \
  --lastname admin \
  --role Admin \
  --email admin@example.com \
  --password admin
  
airflow connections delete postgres_default || true
airflow connections add postgres_default \
  --conn-type postgres \
  --conn-host postgres \
  --conn-port 5432 \
  --conn-login airflow \
  --conn-password airflow \
  --conn-schema airflow

echo "Airflow init successfully with data-forge pattern!"
