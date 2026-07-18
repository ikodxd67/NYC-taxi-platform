"""Общая конфигурация пайплайна, читается из переменных окружения контейнера.

Значения по умолчанию совпадают с docker-compose/.env, поэтому DAG-и работают
"из коробки" без ручной настройки Airflow Connections.
"""
import os

# --- MinIO / S3 (data lake) ---
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")
MINIO_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "taxi-lake")

# --- Источник данных: NYC TLC Yellow Taxi (месячные parquet) ---
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TAXI_TYPE = "yellow"

# Раскладка слоёв в бакете (medallion).
BRONZE_PREFIX = "bronze"
SILVER_PREFIX = "silver"


def bronze_key(month: str) -> str:
    """S3-ключ для сырого файла месяца, напр. bronze/yellow/yellow_tripdata_2023-01.parquet."""
    return f"{BRONZE_PREFIX}/{TAXI_TYPE}/{TAXI_TYPE}_tripdata_{month}.parquet"


def tlc_url(month: str) -> str:
    """URL исходного файла на CDN TLC для указанного месяца (YYYY-MM)."""
    return f"{TLC_BASE_URL}/{TAXI_TYPE}_tripdata_{month}.parquet"
