"""DAG `ingest_taxi` — Phase 3: загрузка сырых данных NYC Taxi в bronze-слой.

Для каждого месяца скачивает parquet с CDN TLC и кладёт в MinIO (bronze/).
Идемпотентно: если файл уже есть в бакете — скачивание пропускается.
Использует динамический маппинг тасков (по одному таску на месяц).
"""
from __future__ import annotations

import os
import tempfile
from datetime import datetime

import requests
from airflow.decorators import dag, task

from common import config
from common.storage import object_exists, upload_file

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
        key = config.bronze_key(month)

        if object_exists(key):
            print(f"[skip] {key} уже есть в бакете {config.MINIO_BUCKET}")
            return key

        url = config.tlc_url(month)
        print(f"[download] {url}")

        # Скачиваем во временный файл, затем заливаем в MinIO.
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
            tmp_path = tmp.name
        try:
            with requests.get(url, stream=True, timeout=300) as resp:
                resp.raise_for_status()
                with open(tmp_path, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        fh.write(chunk)

            size_mb = os.path.getsize(tmp_path) / 1024 / 1024
            print(f"[upload] {key} ({size_mb:.1f} MB) -> {config.MINIO_BUCKET}")
            upload_file(tmp_path, key)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

        return key

    months = get_months()
    ingest_month.expand(month=months)


ingest_taxi()
