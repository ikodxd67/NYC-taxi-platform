"""DAG `ingest_taxi` — Phase 3: загрузка сырых данных NYC Taxi в bronze-слой.

Для каждого месяца скачивает parquet с CDN TLC и кладёт в MinIO (bronze/).
Идемпотентно: если файл уже есть в бакете — скачивание пропускается.
Использует динамический маппинг тасков (по одному таску на месяц).
"""
from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

from common.ingest import download_month_to_bronze

# Месяцы для загрузки по умолчанию. Можно переопределить при ручном запуске
# через params -> "months".
DEFAULT_MONTHS = ["2023-01", "2023-02", "2023-03"]


@dag(
    dag_id="ingest_taxi",
    description="Скачивание NYC Taxi parquet в bronze-слой MinIO",
    schedule=None,  # запускается вручную или из общего пайплайна
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["nyc-taxi", "bronze", "ingestion"],
    params={"months": DEFAULT_MONTHS},
)
def ingest_taxi():

    @task
    def get_months(**context) -> list[str]:
        """Список месяцев из params (или значения по умолчанию)."""
        return context["params"].get("months", DEFAULT_MONTHS)

    @task
    def ingest_month(month: str) -> str:
        """Скачивает parquet за месяц и грузит в bronze, если его там ещё нет."""
        return download_month_to_bronze(month)

    months = get_months()
    ingest_month.expand(month=months)


ingest_taxi()
