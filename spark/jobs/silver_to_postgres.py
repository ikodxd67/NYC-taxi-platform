"""Spark job: silver (S3) -> Postgres raw.yellow_trips (Phase 5).

Читает очищенный silver-слой и грузит в warehouse через JDBC.
Полная перезапись таблицы (TRUNCATE + INSERT): источник правды — data lake,
Postgres — витрина для dbt/BI, поэтому перезапись безопасна и идемпотентна.

Запуск:
    spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.4 \
        silver_to_postgres.py
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import SparkSession


def build_spark(app_name: str = "silver_to_postgres") -> SparkSession:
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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "taxi-lake"))
    parser.add_argument("--pg-host", default=os.getenv("PG_HOST", "postgres"))
    parser.add_argument("--pg-db", default=os.getenv("POSTGRES_DB", "taxi"))
    parser.add_argument("--pg-user", default=os.getenv("POSTGRES_USER", "taxi"))
    parser.add_argument(
        "--pg-password", default=os.getenv("POSTGRES_PASSWORD", "taxi_pass")
    )
    args = parser.parse_args()

    spark = build_spark()
    try:
        df = spark.read.parquet(f"s3a://{args.bucket}/silver/yellow")
        rows = df.count()

        jdbc_url = f"jdbc:postgresql://{args.pg_host}:5432/{args.pg_db}"
        (
            df.write.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", "raw.yellow_trips")
            .option("user", args.pg_user)
            .option("password", args.pg_password)
            .option("driver", "org.postgresql.Driver")
            .option("batchsize", 10000)
            # TRUNCATE вместо DROP: на таблице висит view dbt (staging.stg_yellow_trips),
            # и DROP на повторном запуске падает «other objects depend on it».
            .option("truncate", "true")
            .mode("overwrite")
            .save()
        )
        print(f"[postgres] raw.yellow_trips: загружено {rows:,} строк")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
