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
  - pickup_year/pickup_month заполнены (партиционные ключи);
  - по каждому месяцу очистка отбросила не больше --max-dropped строк bronze.

Запуск:
    spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 validate_silver.py \
        --months 2023-01 2023-02 2023-03
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F

from bronze_to_silver import parse_months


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


# За январь–март 2023 очистка отбрасывает 3,9–4,0 % месяца. Проверки диапазонов
# повторяют правила очистки и не видят, если сама очистка выбросила лишнее.
MAX_DROPPED = 0.05


def validate(
    spark: SparkSession, bucket: str, months: list[str], max_dropped: float = MAX_DROPPED
) -> list[str]:
    """Читает silver и прогоняет ожидания; список нарушений (пустой = всё ок)."""
    silver = spark.read.parquet(f"s3a://{bucket}/silver/yellow").cache()
    bronze_rows = {
        m: spark.read.parquet(f"s3a://{bucket}/bronze/yellow/yellow_tripdata_{m}.parquet").count()
        for m in months
    }
    return check(silver) + check_dropped(bronze_rows, rows_by_month(silver), max_dropped)


def rows_by_month(df: DataFrame) -> dict[str, int]:
    """Строк silver по месяцам: {"2023-01": 2945951, ...}."""
    rows = df.groupBy("pickup_year", "pickup_month").count().collect()
    return {f"{r['pickup_year']}-{r['pickup_month']:02d}": r["count"] for r in rows}


def check_dropped(
    bronze: dict[str, int], silver: dict[str, int], max_dropped: float = MAX_DROPPED
) -> list[str]:
    """Сверка bronze и silver по месяцам: сколько строк потеряла очистка."""
    failures = []
    for month, rows_in in bronze.items():
        rows_out = silver.get(month, 0)
        share = 1 - rows_out / rows_in if rows_in else 1.0
        print(f"[dq] {month}: {rows_in:,} -> {rows_out:,}, отброшено {share:.1%}")
        if share > max_dropped:
            failures.append(
                f"{month}: очистка отбросила {share:.1%} строк (допустимо {max_dropped:.1%})"
            )
    return failures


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
    parser.add_argument("--months", nargs="+", required=True, help="YYYY-MM ...")
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "taxi-lake"))
    parser.add_argument("--max-dropped", type=float, default=MAX_DROPPED)
    args = parser.parse_args()

    spark = build_spark()
    try:
        failures = validate(spark, args.bucket, parse_months(args.months), args.max_dropped)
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
