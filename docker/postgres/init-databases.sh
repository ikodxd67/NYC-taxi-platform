#!/bin/bash
# Инициализация Postgres при первом старте:
#  - отдельная БД `airflow` под метаданные оркестратора;
#  - в основной БД (warehouse) создаём схемы raw / staging / analytics
#    под medallion-архитектуру (silver-загрузка и dbt-модели).
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    CREATE DATABASE airflow;
    GRANT ALL PRIVILEGES ON DATABASE airflow TO "$POSTGRES_USER";
    CREATE DATABASE metabase;
    GRANT ALL PRIVILEGES ON DATABASE metabase TO "$POSTGRES_USER";
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE SCHEMA IF NOT EXISTS raw;
    CREATE SCHEMA IF NOT EXISTS staging;
    CREATE SCHEMA IF NOT EXISTS analytics;
EOSQL

echo "Postgres init complete: airflow DB + raw/staging/analytics schemas."
