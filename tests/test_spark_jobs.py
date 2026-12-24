"""Очистка bronze -> silver и DQ-гейт на маленьких DataFrame-ах."""
from datetime import datetime, timedelta

from bronze_to_silver import clean, parse_months
from validate_silver import check, check_dropped, rows_by_month

RAW_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
    "RatecodeID", "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra", "mta_tax",
    "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee",
]


def raw(pickup, minutes=15, passengers=1, distance=2.5, total=20.0, vendor=1):
    """Строка сырого файла TLC (имена колонок как в parquet)."""
    return (vendor, pickup, pickup + timedelta(minutes=minutes), passengers, distance, 1, 161, 237, 1,
            15.0, 1.0, 0.5, 3.0, 0.0, 1.0, total, 2.5, 0.0)


def test_clean_keeps_good_trip_and_adds_fields(spark):
    df = spark.createDataFrame([raw(datetime(2023, 1, 10, 8, 0))], RAW_COLUMNS)
    [row] = clean(df, 2023, 1).collect()
    assert row["vendorid"] == 1 and row["pulocationid"] == 161
    assert row["trip_duration_min"] == 15.0
    assert (row["pickup_year"], row["pickup_month"]) == (2023, 1)


def test_clean_drops_bad_rows(spark):
    good = raw(datetime(2023, 1, 10, 8, 0))
    bad = [
        raw(datetime(2023, 1, 10, 9, 0), passengers=0),        # без пассажиров
        raw(datetime(2023, 1, 10, 9, 0), passengers=9),        # больше 8
        raw(datetime(2023, 1, 10, 9, 0), distance=0.0),        # нулевая дистанция
        raw(datetime(2023, 1, 10, 9, 0), distance=250.0),      # больше 200 миль
        raw(datetime(2023, 1, 10, 9, 0), total=-5.0),          # отрицательная сумма
        raw(datetime(2023, 1, 10, 9, 0), total=1500.0),        # больше 1000 $
        raw(datetime(2023, 1, 10, 9, 0), minutes=-3),          # высадка раньше посадки
        raw(datetime(2023, 1, 10, 9, 0), minutes=800),         # дольше 12 часов
        raw(datetime(2022, 12, 31, 23, 50)),                   # «чужой» месяц в файле января
    ]
    df = spark.createDataFrame([good] + bad, RAW_COLUMNS)
    assert clean(df, 2023, 1).count() == 1


def test_unknown_passenger_count_is_kept(spark):
    # у Flex Fare (payment_type 0) TLC не заполняет passenger_count: поездка настоящая
    rows = [raw(datetime(2023, 1, 10, 8, 0)), raw(datetime(2023, 1, 10, 9, 0), passengers=None)]
    df = clean(spark.createDataFrame(rows, RAW_COLUMNS), 2023, 1)
    assert sorted((r["passenger_count"] for r in df.collect()), key=str) == [1, None]
    assert check(df) == []


def test_dq_gate_still_checks_known_passenger_count(spark):
    from pyspark.sql import functions as F

    df = clean(spark.createDataFrame([raw(datetime(2023, 1, 10, 8, 0))], RAW_COLUMNS), 2023, 1)
    assert check(df.withColumn("passenger_count", F.lit(9))) == ["passenger_count: 1 значений вне диапазона [1, 8]"]
    # послабление только для пассажиров: пустая сумма остаётся нарушением
    assert any(f.startswith("total_amount") for f in check(df.withColumn("total_amount", F.lit(None).cast("double"))))


def test_clean_aligns_types_across_months(spark):
    # в сырье TLC vendorid бывает INT64 в одном месяце и INT32 в другом
    df = spark.createDataFrame([raw(datetime(2023, 2, 1, 8, 0), vendor=2)], RAW_COLUMNS)
    types = dict(clean(df, 2023, 2).dtypes)
    assert types["vendorid"] == "int" and types["payment_type"] == "int" and types["total_amount"] == "double"


def test_parse_months_from_airflow_template():
    assert parse_months(["2023-01 2023-02", "2023-03"]) == ["2023-01", "2023-02", "2023-03"]
    assert parse_months(["2023-01,2023-02"]) == ["2023-01", "2023-02"]


def test_dq_gate_passes_clean_silver(spark):
    df = clean(spark.createDataFrame([raw(datetime(2023, 1, 10, 8, 0))], RAW_COLUMNS), 2023, 1)
    assert check(df) == []


def test_dq_gate_reports_violations(spark):
    df = clean(spark.createDataFrame([raw(datetime(2023, 1, 10, 8, 0))], RAW_COLUMNS), 2023, 1)
    from pyspark.sql import functions as F

    broken = df.withColumn("total_amount", F.lit(5000.0)).withColumn("pulocationid", F.lit(None).cast("int"))
    failures = check(broken)
    assert any(f.startswith("pulocationid: 1 NULL") for f in failures)
    assert any(f.startswith("total_amount: 1 значений вне диапазона") for f in failures)


def test_dq_gate_fails_on_empty_silver(spark):
    df = clean(spark.createDataFrame([raw(datetime(2023, 1, 10, 8, 0))], RAW_COLUMNS), 2023, 1).limit(0)
    assert check(df) == ["silver пустой (0 строк)"]


def test_dropped_share_is_checked_per_month():
    # цифры настоящие: январь 2023 до исправления NULL-пассажиров терял 6 %, после — 3,9 %
    assert check_dropped({"2023-01": 3_066_766}, {"2023-01": 2_945_951}) == []
    [failure] = check_dropped({"2023-01": 3_066_766}, {"2023-01": 2_881_797})
    assert failure.startswith("2023-01: очистка отбросила 6.0%")
    # хороший месяц не прячет плохой, пропавший месяц — это 100 % потерь
    both = check_dropped({"2023-01": 100, "2023-02": 100}, {"2023-01": 100})
    assert both == ["2023-02: очистка отбросила 100.0% строк (допустимо 5.0%)"]
    assert check_dropped({"2023-01": 0}, {}) != []


def test_rows_by_month(spark):
    rows = [raw(datetime(2023, 1, 10, 8, 0)), raw(datetime(2023, 1, 11, 8, 0))]
    assert rows_by_month(clean(spark.createDataFrame(rows, RAW_COLUMNS), 2023, 1)) == {"2023-01": 2}
