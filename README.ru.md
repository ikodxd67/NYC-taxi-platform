# NYC Taxi — сквозная дата-платформа

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) · **Русский**

Пакетный пайплайн на публичном датасете **NYC TLC Yellow Taxi Trips**, который
за один запуск Airflow проходит весь цикл дата-инженерии: загрузка в data lake,
распределённая обработка в Spark, гейт качества данных, загрузка в хранилище и
витрины dbt с тестами. Всё работает в Docker Compose.

> **Про данные.** Здесь **настоящие открытые** данные о поездках TLC
> (помесячные Parquet-файлы NYC Taxi & Limousine Commission). По умолчанию
> пайплайн грузит три месяца: с 2023-01 по 2023-03.

## Главное

- **Один DAG — все слои:** `nyc_taxi_pipeline` идёт от скачивания до
  протестированных витрин; загрузка через динамический маппинг задач, по
  задаче на месяц.
- **Medallion:** bronze (сырой Parquet как есть) → silver (очищено,
  типизировано, партиции по году/месяцу) → gold (витрины dbt).
- **Гейт качества fail-fast:** Spark-задача проверяет not-null и диапазоны на
  silver и останавливает пайплайн до того, как что-то попадёт в хранилище.
- **Spark на standalone-кластере:** задачи сабмитятся из Airflow через
  `SparkSubmitOperator` (client mode); dbt живёт в отдельном venv внутри образа
  Airflow, чтобы его пины не конфликтовали с Airflow.

## Архитектура

```mermaid
flowchart LR
    TLC[NYC TLC<br/>Parquet] -->|ingest, по месяцу| BR[(MinIO<br/>bronze)]
    BR -->|Spark| SV[(MinIO<br/>silver)]
    SV --> DQ{Spark<br/>DQ-гейт}
    DQ -->|Spark JDBC| RAW[(PostgreSQL<br/>raw)]
    RAW -->|dbt| GOLD[(PostgreSQL<br/>витрины analytics)]
    AF[Airflow] -.-> TLC
```

DAG `nyc_taxi_pipeline`:

```
ingest (по таску на месяц) → spark_bronze_to_silver → dq_validate_silver
    → load_postgres → dbt_build
```

- **ingest** — качает parquet TLC в bronze (MinIO), идемпотентно;
- **spark_bronze_to_silver** — Spark чистит и типизирует bronze → silver
  (партиции по году/месяцу);
- **dq_validate_silver** — not-null и диапазоны ключевых полей; при нарушении
  падает и останавливает пайплайн;
- **load_postgres** — Spark грузит silver → Postgres `raw.yellow_trips` (JDBC);
- **dbt_build** — dbt строит витрины gold (`fct_daily_revenue`,
  `fct_hourly_demand`, `fct_zone_stats`) и прогоняет тесты.

## Стек

| Слой | Технология |
|------|-----------|
| Оркестрация | Apache Airflow |
| Data lake | MinIO (S3-совместимый) + Parquet |
| Обработка | Apache Spark 3.5 (PySpark), standalone-кластер |
| Хранилище | PostgreSQL 16 |
| Трансформации | dbt |
| Качество данных | Spark DQ-гейт (fail-fast) + тесты dbt |
| Инфраструктура | Docker Compose |

## Запуск

> **Известная проблема:** `docker-compose.yml` использует `minio/minio:latest`,
> а образы MinIO в сентябре 2026 перестали быть доступны на Docker Hub. Свежий
> `docker compose up` не скачает их, пока озеро не переведено на другое
> S3-совместимое хранилище.

```bash
git clone https://github.com/ikodxd67/NYC-taxi-platform.git
cd NYC-taxi-platform
cp .env.example .env
docker compose build
docker compose up -d
```

| Сервис | URL | Логин |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Spark UI | http://localhost:8081 | — |

Запустить пайплайн: Airflow UI → DAG `nyc_taxi_pipeline` → Trigger.

Подготовка окружения на Windows (WSL2, Docker Desktop) — в [SETUP.md](SETUP.md).

## Структура

```
docker-compose.yml      весь стек
.env.example            шаблон конфигурации
dags/                   DAG-и Airflow (ingest_taxi, nyc_taxi_pipeline)
spark/jobs/             PySpark-задачи (bronze→silver, DQ-гейт, silver→Postgres)
dbt/                    dbt-проект (staging → marts)
data/                   локальный кеш (не в git)
```

## Чего здесь нет

- **Пока нет BI-дашборда.** Metabase есть в compose, но дашборд поверх витрин
  `analytics` не собран.
- **Нет тестов и CI** для кода на Python и Spark; качество держится только на
  DQ-гейте и тестах dbt во время запуска.
- **Полная перезапись, а не инкремент:** каждый запуск переписывает выбранные
  месяцы; витрины — плоские агрегаты без измерений и SCD.
- **Нет замеров.** Измеренных цифр производительности в проекте пока нет.

## Лицензия

[MIT](LICENSE)
