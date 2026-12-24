"""Spark job: bronze -> silver (Phase 4).

Читает сырые parquet NYC Yellow Taxi из S3 (bronze/), чистит и типизирует,
добавляет вычисляемые поля и пишет в silver/ партиционированно по году/месяцу.

Запуск (через spark-submit из Airflow или вручную):
    spark-submit --master spark://spark-master:7077 \
        --packages org.apache.hadoop:hadoop-aws:3.3.4 \
        bronze_to_silver.py --months 2023-01 2023-02 2023-03

Правила очистки (типичны для NYC Taxi и легко объяснимы на собеседовании):
  - passenger_count в [1, 8] или NULL (у Flex Fare TLC его не заполняет)
  - trip_distance в (0, 200] миль
  - total_amount в (0, 1000] $
  - posadka раньше высадки; длительность в (0, 12ч]
  - дата посадки внутри загружаемого месяца (в сырых данных бывают "чужие" месяцы)
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession, functions as F


def build_spark(app_name: str = "bronze_to_silver") -> SparkSession:
    """SparkSession с настройками доступа к S3 через s3a."""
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


def clean(df: DataFrame, year: int, mon: int) -> DataFrame:
    """Чистая трансформация bronze -> silver без ввода-вывода (её гоняют unit-тесты)."""
    return (
        df
        # Единый нижний регистр имён колонок (в сырье они CamelCase).
        .select([F.col(c).alias(c.lower()) for c in df.columns])
        # Каноническая схема: в сырье TLC типы гуляют от месяца к месяцу
        # (vendorid бывает INT32 и INT64) — silver обязан это выровнять,
        # иначе union по партициям ломается при чтении.
        .withColumn("vendorid", F.col("vendorid").cast("int"))
        .withColumn("ratecodeid", F.col("ratecodeid").cast("int"))
        .withColumn("pulocationid", F.col("pulocationid").cast("int"))
        .withColumn("dolocationid", F.col("dolocationid").cast("int"))
        .withColumn("payment_type", F.col("payment_type").cast("int"))
        .withColumn("passenger_count", F.col("passenger_count").cast("int"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn("extra", F.col("extra").cast("double"))
        .withColumn("mta_tax", F.col("mta_tax").cast("double"))
        .withColumn("tip_amount", F.col("tip_amount").cast("double"))
        .withColumn("tolls_amount", F.col("tolls_amount").cast("double"))
        .withColumn(
            "improvement_surcharge", F.col("improvement_surcharge").cast("double")
        )
        .withColumn(
            "congestion_surcharge", F.col("congestion_surcharge").cast("double")
        )
        .withColumn("airport_fee", F.col("airport_fee").cast("double"))
        .withColumn("total_amount", F.col("total_amount").cast("double"))
        # Вычисляемые поля.
        .withColumn(
            "trip_duration_min",
            (
                F.unix_timestamp("tpep_dropoff_datetime")
                - F.unix_timestamp("tpep_pickup_datetime")
            )
            / 60.0,
        )
        .withColumn("pickup_year", F.year("tpep_pickup_datetime"))
        .withColumn("pickup_month", F.month("tpep_pickup_datetime"))
        # Фильтры качества.
        # NULL.between(...) даёт NULL, и filter молча выбросил бы настоящую поездку.
        .filter(
            F.col("passenger_count").isNull()
            | F.col("passenger_count").between(1, 8)
        )
        .filter((F.col("trip_distance") > 0) & (F.col("trip_distance") <= 200))
        .filter((F.col("total_amount") > 0) & (F.col("total_amount") <= 1000))
        .filter(
            (F.col("trip_duration_min") > 0) & (F.col("trip_duration_min") <= 720)
        )
        # Оставляем только поездки "своего" месяца.
        .filter(
            (F.col("pickup_year") == int(year))
            & (F.col("pickup_month") == int(mon))
        )
    )


def transform_month(spark: SparkSession, bucket: str, month: str) -> dict:
    """Обрабатывает один месяц: чтение bronze -> очистка -> запись silver.

    Возвращает статистику {rows_in, rows_out} для логов/валидации.
    """
    bronze_path = f"s3a://{bucket}/bronze/yellow/yellow_tripdata_{month}.parquet"
    silver_path = f"s3a://{bucket}/silver/yellow"

    df = spark.read.parquet(bronze_path)
    rows_in = df.count()

    year, mon = month.split("-")
    cleaned = clean(df, int(year), int(mon))

    rows_out = cleaned.count()

    (
        cleaned.repartition(4)
        .write.mode("overwrite")
        # Перезаписываем только партиции текущего месяца (идемпотентность).
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("pickup_year", "pickup_month")
        .parquet(silver_path)
    )

    return {"month": month, "rows_in": rows_in, "rows_out": rows_out}


def parse_months(tokens: list[str]) -> list[str]:
    """Поддерживаем и `--months 2023-01 2023-02`, и `--months "2023-01 2023-02"`
    (Airflow передаёт список месяцев одним шаблонизированным аргументом)."""
    return [m for token in tokens for m in token.replace(",", " ").split()]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", nargs="+", required=True, help="YYYY-MM ...")
    parser.add_argument(
        "--bucket", default=os.getenv("S3_BUCKET", "taxi-lake")
    )
    args = parser.parse_args()

    months = parse_months(args.months)

    spark = build_spark()
    spark.conf.set(
        "spark.sql.sources.partitionOverwriteMode", "dynamic"
    )

    try:
        for month in months:
            stats = transform_month(spark, args.bucket, month)
            dropped = stats["rows_in"] - stats["rows_out"]
            pct = 100.0 * dropped / max(stats["rows_in"], 1)
            print(
                f"[silver] {month}: {stats['rows_in']:,} -> {stats['rows_out']:,} "
                f"строк (отфильтровано {dropped:,}, {pct:.1f}%)"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
