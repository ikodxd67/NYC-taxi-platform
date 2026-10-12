# NYC Taxi — end-to-end data platform

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** · [Русский](README.ru.md)

A batch pipeline over the public **NYC TLC Yellow Taxi Trips** dataset that
covers the whole data engineering loop in one Airflow run: ingestion into a
data lake, distributed processing in Spark, a data quality gate, loading into
a warehouse and dbt marts with tests. Everything runs in Docker Compose.

> **About the data.** This project uses the **real public** TLC trip records
> (monthly Parquet files from the NYC Taxi & Limousine Commission). By default
> the pipeline loads three months: 2023-01 to 2023-03.

## Key points

- **One DAG, all layers:** `nyc_taxi_pipeline` goes from download to tested
  marts; ingestion uses dynamic task mapping, one task per month.
- **Medallion layout:** bronze (raw Parquet as is) → silver (cleaned, typed,
  partitioned by year/month) → gold (dbt marts).
- **Fail-fast quality gate:** a Spark job checks not-null and value ranges on
  silver and stops the pipeline before anything reaches the warehouse.
- **Spark on a standalone cluster:** jobs are submitted from Airflow with
  `SparkSubmitOperator` (client mode); dbt lives in its own venv inside the
  Airflow image so its pins do not clash with Airflow.

## Architecture

```mermaid
flowchart LR
    TLC[NYC TLC<br/>Parquet] -->|ingest, per month| BR[(MinIO<br/>bronze)]
    BR -->|Spark| SV[(MinIO<br/>silver)]
    SV --> DQ{Spark<br/>DQ gate}
    DQ -->|Spark JDBC| RAW[(PostgreSQL<br/>raw)]
    RAW -->|dbt| GOLD[(PostgreSQL<br/>analytics marts)]
    AF[Airflow] -.-> TLC
```

DAG `nyc_taxi_pipeline`:

```
ingest (one task per month) → spark_bronze_to_silver → dq_validate_silver
    → load_postgres → dbt_build
```

- **ingest** — downloads TLC Parquet into bronze (MinIO), idempotent;
- **spark_bronze_to_silver** — Spark cleans and types bronze → silver
  (partitioned by year/month);
- **dq_validate_silver** — not-null and range checks on key fields; fails
  and stops the pipeline on violation;
- **load_postgres** — Spark loads silver → Postgres `raw.yellow_trips` (JDBC);
- **dbt_build** — dbt builds the gold marts (`fct_daily_revenue`,
  `fct_hourly_demand`, `fct_zone_stats`) and runs their tests.

## Stack

| Layer | Technology |
|------|-----------|
| Orchestration | Apache Airflow |
| Data lake | MinIO (S3-compatible) + Parquet |
| Processing | Apache Spark 3.5 (PySpark), standalone cluster |
| Warehouse | PostgreSQL 16 |
| Transformations | dbt |
| Data quality | Spark DQ gate (fail-fast) + dbt tests |
| Infrastructure | Docker Compose |

## Running it

> **Known issue:** `docker-compose.yml` uses `minio/minio:latest`, and MinIO
> images stopped being available on Docker Hub in September 2026. A fresh
> `docker compose up` will fail to pull them until the lake is moved to
> another S3-compatible store.

```bash
git clone https://github.com/ikodxd67/NYC-taxi-platform.git
cd NYC-taxi-platform
cp .env.example .env
docker compose build
docker compose up -d
```

| Service | URL | Login |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI | http://localhost:8081 | — |

Run the pipeline: Airflow UI → DAG `nyc_taxi_pipeline` → Trigger.

Windows setup notes (WSL2, Docker Desktop) are in [SETUP.md](SETUP.md)
(in Russian).

## Layout

```
docker-compose.yml      the whole stack
.env.example            configuration template
dags/                   Airflow DAGs (ingest_taxi, nyc_taxi_pipeline)
spark/jobs/             PySpark jobs (bronze→silver, DQ gate, silver→Postgres)
dbt/                    dbt project (staging → marts)
data/                   local cache (not in git)
```

## What is not here

- **No BI dashboard yet.** Metabase is in the compose file, but the dashboard
  over the `analytics` marts has not been built.
- **No tests or CI** for the Python and Spark code; quality is enforced only
  by the DQ gate and dbt tests at run time.
- **Full reload, not incremental:** each run rewrites the selected months;
  the marts are flat aggregates without dimensions or SCD.
- **No benchmarks.** The project has no measured performance numbers yet.

## License

[MIT](LICENSE)
