"""DAG `nyc_taxi_pipeline` — сквозной end-to-end пайплайн (Phase 7).

Связывает все слои medallion-архитектуры в один запуск:

    ingest ──► spark_bronze_to_silver ──► dq_validate_silver
           ──► load_postgres ──► dbt_build

  1. ingest                — качает parquet TLC в bronze (S3), по таску на месяц;
  2. spark_bronze_to_silver — Spark чистит/типизирует bronze -> silver;
  3. dq_validate_silver     — гейт качества: падает, если silver нарушает контракт;
  4. load_postgres          — Spark грузит silver -> Postgres raw.yellow_trips;
  5. dbt_build              — dbt строит витрины (gold) и прогоняет тесты.

Spark-шаги сабмитятся в standalone-кластер (spark://spark-master:7077) через
SparkSubmitOperator в client-режиме. dbt запускается из изолированного venv
(/opt/dbt-venv), чтобы его зависимости не конфликтовали с Airflow.
"""
from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)

from common.ingest import download_month_to_bronze

DEFAULT_MONTHS = ["2023-01", "2023-02", "2023-03"]

# Пути внутри контейнера Airflow (см. volume-монтирования в docker-compose).
SPARK_JOBS = "/opt/airflow/spark/jobs"
DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/opt/dbt-venv/bin/dbt"

# jar-ы, которые Spark докачивает через Ivy при сабмите (client mode).
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.4"


@dag(
    dag_id="nyc_taxi_pipeline",
    description="End-to-end: ingest -> Spark silver -> DQ -> Postgres -> dbt",
    schedule=None,  # запускается вручную (демо) — при желании ставится cron
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["nyc-taxi", "pipeline", "end-to-end"],
    params={"months": DEFAULT_MONTHS},
)
def nyc_taxi_pipeline():

    @task
    def get_months(**context) -> list[str]:
        """Список месяцев из params (или значения по умолчанию)."""
        return context["params"].get("months", DEFAULT_MONTHS)

    @task
    def ingest(month: str) -> str:
        """Скачивает месяц в bronze (идемпотентно)."""
        return download_month_to_bronze(month)

    # 1. Ингестия: динамический маппинг — по одному таску на месяц.
    months = get_months()
    bronze = ingest.expand(month=months)

    # 2. bronze -> silver. Список месяцев передаём одним шаблонным аргументом;
    #    джоб сам разбивает его по пробелам (см. bronze_to_silver.main).
    spark_silver = SparkSubmitOperator(
        task_id="spark_bronze_to_silver",
        conn_id="spark_default",
        application=f"{SPARK_JOBS}/bronze_to_silver.py",
        packages=HADOOP_AWS,
        application_args=["--months", "{{ ' '.join(params.months) }}"],
        verbose=False,
    )

    # 3. Гейт качества silver (fail-fast перед загрузкой в warehouse).
    dq_validate = SparkSubmitOperator(
        task_id="dq_validate_silver",
        conn_id="spark_default",
        application=f"{SPARK_JOBS}/validate_silver.py",
        packages=HADOOP_AWS,
        application_args=["--months", "{{ ' '.join(params.months) }}"],
        verbose=False,
    )

    # 4. silver -> Postgres raw.yellow_trips (полная перезапись).
    load_postgres = SparkSubmitOperator(
        task_id="load_postgres",
        conn_id="spark_default",
        application=f"{SPARK_JOBS}/silver_to_postgres.py",
        packages=f"{HADOOP_AWS},{POSTGRES_JDBC}",
        verbose=False,
    )

    # 5. dbt: staging-вью + витрины (gold) + тесты (dbt build = run + test).
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"DBT_PROFILES_DIR={DBT_DIR} {DBT_BIN} build "
            f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"
        ),
    )

    bronze >> spark_silver >> dq_validate >> load_postgres >> dbt_build


nyc_taxi_pipeline()
