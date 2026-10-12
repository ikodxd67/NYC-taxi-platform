"""Переиспользуемая логика загрузки сырых данных в bronze-слой.

Вынесена из DAG `ingest_taxi`, чтобы её могли использовать и standalone-DAG
ингестии, и общий end-to-end пайплайн `nyc_taxi_pipeline` без дублирования кода.
"""
from __future__ import annotations

import os
import tempfile

import requests

from common import config
from common.storage import ensure_bucket, object_exists, upload_file


def download_month_to_bronze(month: str) -> str:
    """Скачивает parquet за месяц и грузит в bronze, если его там ещё нет.

    Идемпотентно: повторный запуск на уже загруженном месяце — no-op.
    Возвращает S3-ключ объекта в бакете.
    """
    key = config.bronze_key(month)

    ensure_bucket()
    if object_exists(key):
        print(f"[skip] {key} уже есть в бакете {config.S3_BUCKET}")
        return key

    url = config.tlc_url(month)
    print(f"[download] {url}")

    # Скачиваем во временный файл, затем заливаем в S3.
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = tmp.name
    try:
        with requests.get(url, stream=True, timeout=300) as resp:
            resp.raise_for_status()
            with open(tmp_path, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    fh.write(chunk)

        size_mb = os.path.getsize(tmp_path) / 1024 / 1024
        print(f"[upload] {key} ({size_mb:.1f} MB) -> {config.S3_BUCKET}")
        upload_file(tmp_path, key)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)

    return key
