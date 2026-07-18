"""Тонкая обёртка над boto3 для работы с MinIO (S3-совместимое хранилище)."""
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from common import config


def s3_client():
    """Клиент S3, настроенный на MinIO-эндпоинт из окружения."""
    return boto3.client(
        "s3",
        endpoint_url=config.MINIO_ENDPOINT,
        aws_access_key_id=config.MINIO_ACCESS_KEY,
        aws_secret_access_key=config.MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def object_exists(key: str, bucket: str = config.MINIO_BUCKET) -> bool:
    """True, если объект уже лежит в бакете (для идемпотентной загрузки)."""
    client = s3_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as err:
        if err.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return False
        raise


def upload_file(local_path: str, key: str, bucket: str = config.MINIO_BUCKET) -> None:
    """Загружает локальный файл в бакет под указанным ключом."""
    s3_client().upload_file(local_path, bucket, key)
