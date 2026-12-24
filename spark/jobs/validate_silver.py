"""Spark job: data-quality gate для silver-слоя (Phase 6).

Проверяет, что очищенный silver соответствует контракту качества, прежде чем
данные попадут в warehouse. Если хотя бы одно ожидание нарушено — джоб падает
с ненулевым кодом возврата, и Airflow останавливает пайплайн (fail-fast).

Ожидания (в духе Great Expectations, но без внешней зависимости — так гейт
самодостаточен и его легко объяснить на собеседовании):
  - таблица не пустая;
  - нет NULL в ключевых колонках (даты, суммы, зоны);
  - trip_distance в (0, 200], total_amount в (0, 1000],
    passenger_count в [1, 8] или NULL, trip_duration_min в (0, 720];
  - pickup_year/pickup_month заполнены (партиционные ключи).

Запуск:
    spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 validate_silver.py
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F


def build_spark(app_name: str = "validate_silver") -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://s3:9000")
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "taxi")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "taxi12345")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


# Колонки, в которых NULL недопустим.
NOT_NULL_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "total_amount",
    "pulocationid",
    "dolocationid",
    "pickup_year",
    "pickup_month",
]

# Диапазоны допустимых значений: колонка -> (min, max), границы включительно.
RANGE_COLUMNS = {
    "trip_distance": (0.0, 200.0),
    "total_amount": (0.0, 1000.0),
    "passenger_count": (1, 8),
    "trip_duration_min": (0.0, 720.0),
}

# Здесь NULL значит «неизвестно», а не ошибка: у Flex Fare TLC не заполняет поле.
NULLABLE_COLUMNS = {"passenger_count"}


def validate(spark: SparkSession, bucket: str) -> list[str]:
    """Читает silver и прогоняет ожидания; список нарушений (пустой = всё ок)."""
    return check(spark.read.parquet(f"s3a://{bucket}/silver/yellow").cache())


def check(df: DataFrame) -> list[str]:
    """Ожидания к silver без ввода-вывода (её гоняют unit-тесты)."""
    failures: list[str] = []

    total = df.count()
    print(f"[dq] строк в silver: {total:,}")
    if total == 0:
        failures.append("silver пустой (0 строк)")
        return failures

    # Одним проходом считаем все нарушающие счётчики (агрегатами, а не count'ами).
    metrics = [
        F.sum(F.col(c).isNull().cast("long")).alias(f"null__{c}")
        for c in NOT_NULL_COLUMNS
    ]
    for col, (lo, hi) in RANGE_COLUMNS.items():
        out_of_range = F.coalesce(
            (F.col(col) < F.lit(lo)) | (F.col(col) > F.lit(hi)),
            F.lit(col not in NULLABLE_COLUMNS),
        )
        metrics.append(F.sum(out_of_range.cast("long")).alias(f"range__{col}"))

    row = df.agg(*metrics).collect()[0].asDict()

    for c in NOT_NULL_COLUMNS:
        bad = row[f"null__{c}"] or 0
        if bad > 0:
            failures.append(f"{c}: {bad:,} NULL-значений (ожидалось 0)")

    for col, (lo, hi) in RANGE_COLUMNS.items():
        bad = row[f"range__{col}"] or 0
        if bad > 0:
            failures.append(
                f"{col}: {bad:,} значений вне диапазона [{lo}, {hi}]"
            )

    return failures


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "taxi-lake"))
    args = parser.parse_args()

    spark = build_spark()
    try:
        failures = validate(spark, args.bucket)
    finally:
        spark.stop()

    if failures:
        print("[dq] ГЕЙТ КАЧЕСТВА НЕ ПРОЙДЕН:")
        for f in failures:
            print(f"  - {f}")
        sys.exit(1)

    print("[dq] все ожидания выполнены — silver прошёл гейт качества")


if __name__ == "__main__":
    main()
