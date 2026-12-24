# NYC Taxi — end-to-end data platform

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** · [Русский](README.ru.md)

A batch pipeline over the public **NYC TLC Yellow Taxi Trips** dataset that
covers the whole data engineering loop in one Airflow run: ingestion into a
data lake, distributed processing in Spark, a data quality gate, loading into
a warehouse, dbt marts with tests and a star schema for a Power BI dashboard.
The pipeline runs in Docker Compose; unit tests and dbt run in GitHub Actions.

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
- **Star schema for BI:** `dim_date`, `dim_zone` (official TLC zone lookup),
  `dim_payment_type` and `fct_trips_hourly` at day × hour × pickup zone ×
  payment type grain: 8.8M trips become 370K rows that Power BI imports fast.
  Only sums are stored, averages are DAX measures.
- **Tests and CI:** pytest covers the Spark cleaning rules, the DQ gate and the
  idempotent ingest (local Spark); CI also runs `dbt build` on Postgres with a
  fixture, including a reconciliation test (fact vs staging trips and revenue).
- **Spark on a standalone cluster:** jobs are submitted from Airflow with
  `SparkSubmitOperator` (client mode); dbt lives in its own venv inside the
  Airflow image so its pins do not clash with Airflow.

## Dashboard

Power BI over the star schema (`powerbi/NYCTaxi.pbip`), three months of 2023:

![Power BI dashboard: trips, revenue, average fare, tip share, revenue by day, payment types, trips by hour, revenue by pickup zone](docs/powerbi-dashboard.png)

## Architecture

```mermaid
flowchart LR
    TLC[NYC TLC<br/>Parquet] -->|ingest, per month| BR[(S3, SeaweedFS<br/>bronze)]
    BR -->|Spark| SV[(S3, SeaweedFS<br/>silver)]
    SV --> DQ{Spark<br/>DQ gate}
    DQ -->|Spark JDBC| RAW[(PostgreSQL<br/>raw)]
    RAW -->|dbt| GOLD[(PostgreSQL<br/>analytics: marts + star)]
    GOLD --> PBI[Power BI<br/>dashboard]
    AF[Airflow] -.-> TLC
```

DAG `nyc_taxi_pipeline`:

```
ingest (one task per month) → spark_bronze_to_silver → dq_validate_silver
    → load_postgres → dbt_build
```

- **ingest** — downloads TLC Parquet into bronze (S3), idempotent;
- **spark_bronze_to_silver** — Spark cleans and types bronze → silver
  (partitioned by year/month);
- **dq_validate_silver** — not-null and range checks on key fields, plus the share
  of rows the cleaning dropped per month (bronze vs silver, at most 5 %); fails
  and stops the pipeline on violation;
- **load_postgres** — Spark loads silver → Postgres `raw.yellow_trips` (JDBC);
- **dbt_build** — dbt loads the TLC reference seeds, builds the marts
  (`fct_daily_revenue`, `fct_hourly_demand`, `fct_zone_stats`) and the star
  for BI (`dim_*`, `fct_trips_hourly`), and runs their tests.

### Numbers from a run (2023-01 … 2023-03, 2026-10-21)

| Step | Rows |
|---|---|
| bronze (raw TLC files) | 9,384,487 |
| silver after cleaning | 8,799,775 (≈6 % dropped: zero passengers, bad distance/amount/duration, foreign months) |
| `raw.yellow_trips` in Postgres | 8,799,775 |
| `fct_trips_hourly` | 370,014 |
| dbt build | 37 of 37 steps passed |

**Fixed after this run:** the filter `passenger_count between 1 and 8` also
dropped trips where the count is NULL. TLC leaves it empty for Flex Fare trips,
so 216,402 real trips worth $6.4M disappeared, and the quality gate stayed green
because it repeated the same rule. Now the trip is kept with an unknown count,
and passengers per trip is averaged only over trips where it is known. The fixed
cleaning job on the same three files keeps 9,016,177 trips (3.9 % dropped), which
gives 458,103 rows at the `fct_trips_hourly` grain. The table above and the
dashboard screenshot are from the run before the fix.

## Stack

| Layer | Technology |
|------|-----------|
| Orchestration | Apache Airflow |
| Data lake | SeaweedFS (S3 API) + Parquet |
| Processing | Apache Spark 3.5 (PySpark), standalone cluster |
| Warehouse | PostgreSQL 16 |
| Transformations | dbt |
| Data quality | Spark DQ gate (fail-fast) + dbt tests |
| BI | Power BI (project in `powerbi/`, `.pbip` text format) |
| Tests / CI | pytest + GitHub Actions (pytest, dbt build on Postgres) |
| Infrastructure | Docker Compose |

## Running it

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
| SeaweedFS filer (lake browser) | http://localhost:8888 | — |
| Spark UI | http://localhost:8081 | — |

Run the pipeline: Airflow UI → DAG `nyc_taxi_pipeline` → Trigger.

Dashboard: open `powerbi/NYCTaxi.pbip` in Power BI Desktop, enter the
Postgres login from `.env` (`localhost:5432`, database `taxi`) and refresh.

Tests (Java and PySpark live in the Airflow image):

```bash
docker compose run --rm --no-deps -v "$PWD:/repo" -w /repo --entrypoint bash \
  airflow-scheduler -c "pip install -q pytest==8.3.3 && python -m pytest -q"
```

Windows setup notes (WSL2, Docker Desktop) are in [SETUP.md](SETUP.md)
(in Russian).

## Layout

```
docker-compose.yml      the whole stack
.env.example            configuration template
dags/                   Airflow DAGs (ingest_taxi, nyc_taxi_pipeline)
spark/jobs/             PySpark jobs (bronze→silver, DQ gate, silver→Postgres)
dbt/                    dbt project (seeds → staging → marts + star for BI)
tests/                  pytest (Spark cleaning, DQ gate, ingest)
powerbi/                Power BI project (model in TMDL, report in PBIR)
.github/workflows/      CI
data/                   local cache (not in git)
```

## What is not here

- **Full reload, not incremental:** each run rewrites the selected months and
  reloads `raw.yellow_trips`; no SCD (the TLC dimensions do not change).
- **No benchmarks.** The project has no measured performance numbers yet.

## License

[MIT](LICENSE)
