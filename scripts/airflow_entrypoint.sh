#!/bin/bash
# Airflow container entrypoint.
# Runs the metadata migration, normalises the session table for older
# SQLAlchemy versions, pre-creates the dwh schema expected by the Load
# step, and seeds the default admin user and Postgres connection.

if [[ -z "${AIRFLOW_UID}" ]]; then
  export AIRFLOW_UID=$(id -u)
fi
mkdir -p /opt/airflow/{logs,dags,plugins,scripts,spark_jobs,data,data/raw,data/processed}
chown -R "${AIRFLOW_UID}:0" /opt/airflow/

/entrypoint airflow db migrate && \
python -c "
from airflow.settings import engine
from sqlalchemy import text
with engine.begin() as conn:
    conn.execute(text('ALTER TABLE session ALTER COLUMN expiry TYPE timestamp without time zone;'))
    conn.execute(text('CREATE SCHEMA IF NOT EXISTS dwh;'))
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

echo "Airflow initialised."
