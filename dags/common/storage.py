"""Тонкая обёртка над boto3 для работы с S3-совместимым хранилищем (SeaweedFS)."""
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from common import config


def s3_client():
    """Клиент S3, настроенный на S3-эндпоинт из окружения."""
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(bucket: str = config.S3_BUCKET) -> None:
    """Создаёт бакет, если его ещё нет (отдельного init-контейнера у SeaweedFS нет)."""
    client = s3_client()
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as err:
        if err.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        try:
            client.create_bucket(Bucket=bucket)
        except ClientError as create_err:
            # Таски по месяцам идут параллельно: бакет мог создать соседний.
            if create_err.response["Error"]["Code"] not in (
                "BucketAlreadyOwnedByYou",
                "BucketAlreadyExists",
            ):
                raise


def object_exists(key: str, bucket: str = config.S3_BUCKET) -> bool:
    """True, если объект уже лежит в бакете (для идемпотентной загрузки)."""
    client = s3_client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as err:
        if err.response["Error"]["Code"] in ("404", "NoSuchKey"):
            return False
        raise


def upload_file(local_path: str, key: str, bucket: str = config.S3_BUCKET) -> None:
    """Загружает локальный файл в бакет под указанным ключом."""
    s3_client().upload_file(local_path, bucket, key)
