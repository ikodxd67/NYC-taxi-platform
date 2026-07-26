# NYC Taxi — End-to-End Data Platform

Продакшн-подобный дата-пайплайн на публичном датасете **NYC TLC Yellow Taxi Trips**.
Показывает полный цикл дата-инженерии: оркестрация → data lake → распределённая обработка
→ warehouse → трансформации → качество данных → BI. Весь стек поднимается одной командой
`docker compose up`.

## Архитектура

```
┌──────────────┐   ┌─────────────────────────── Apache Airflow (оркестрация) ───────────────────────────┐
│  NYC TLC      │   │                                                                                     │
│  parquet      │──►│  ingest ──► spark_transform ──► dq_validate ──► load_postgres ──► dbt_build         │
│  (источник)   │   │     │              │                  │               │               │             │
└──────────────┘   └─────┼──────────────┼──────────────────┼───────────────┼───────────────┼─────────────┘
                         ▼              ▼                  ▼               ▼               ▼
                    ┌─────────┐   ┌─────────┐        ┌─────────┐   ┌───────────┐   ┌───────────┐
                    │ MinIO   │   │  Spark  │        │  Spark  │   │ PostgreSQL│   │ PostgreSQL│
                    │ bronze/ │──►│ (silver)│───────►│ DQ-гейт │   │  (raw)    │──►│ analytics │
                    │ (raw)   │   │         │        │         │   │           │   │ (dbt gold)│
                    └─────────┘   └─────────┘        └─────────┘   └───────────┘   └─────┬─────┘
                                                                                          ▼
                                                                                    ┌──────────┐
                                                                                    │ Metabase │
                                                                                    │ дашборд  │
                                                                                    └──────────┘
```

**Medallion-архитектура:** bronze (сырьё как есть) → silver (очищено, типизировано) →
gold (агрегированные витрины для аналитики).

## Стек

| Слой | Технология |
|------|-----------|
| Оркестрация | Apache Airflow |
| Data Lake | MinIO (S3-совместимый) + Parquet |
| Обработка | Apache Spark (PySpark) |
| Warehouse | PostgreSQL |
| Трансформации | dbt |
| Качество данных | Spark DQ-гейт (fail-fast) + dbt tests |
| Визуализация | Metabase |
| Инфраструктура | Docker Compose |

## Быстрый старт

```bash
git clone <repo>
cd nyc-taxi-platform
cp .env.example .env
docker compose up -d
```

| Сервис | URL | Логин |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Metabase | http://localhost:3000 | (мастер при первом входе) |
| Spark UI | http://localhost:8081 | — |

Запустить пайплайн: Airflow UI → DAG `nyc_taxi_pipeline` → Trigger.

## Структура репозитория

```
nyc-taxi-platform/
├── docker-compose.yml      # весь стек
├── .env.example            # шаблон конфигурации
├── dags/                   # Airflow DAG-и (ingest_taxi, nyc_taxi_pipeline)
├── spark/jobs/             # PySpark задачи (bronze→silver, DQ-гейт, silver→Postgres)
├── dbt/                    # dbt-проект (staging → marts)
├── scripts/                # helper-скрипты
└── data/                   # локальный кеш (не в git)
```

## Пайплайн end-to-end

DAG `nyc_taxi_pipeline` связывает все слои в один запуск:

```
ingest (по таску на месяц) → spark_bronze_to_silver → dq_validate_silver
    → load_postgres → dbt_build
```

- **ingest** — качает parquet TLC в bronze (MinIO), идемпотентно;
- **spark_bronze_to_silver** — Spark чистит/типизирует bronze → silver (партиции по году/месяцу);
- **dq_validate_silver** — гейт качества: not-null и диапазоны ключевых полей;
  падает и останавливает пайплайн при нарушении (fail-fast);
- **load_postgres** — Spark грузит silver → Postgres `raw.yellow_trips` (JDBC);
- **dbt_build** — dbt строит витрины gold (`fct_daily_revenue`, `fct_hourly_demand`,
  `fct_zone_stats`) и прогоняет тесты.

Spark-шаги сабмитятся в standalone-кластер через `SparkSubmitOperator` (client mode);
dbt изолирован в отдельном venv, чтобы его пины не конфликтовали с Airflow.

## Статус разработки

- [x] Phase 1 — каркас репозитория
- [x] Phase 2 — инфраструктура (docker-compose)
- [x] Phase 3 — ingestion (bronze)
- [x] Phase 4 — обработка Spark (silver)
- [x] Phase 5 — warehouse + dbt (gold)
- [x] Phase 6 — качество данных (Spark DQ-гейт + dbt tests)
- [x] Phase 7 — оркестрация end-to-end (`nyc_taxi_pipeline`)
- [ ] Phase 8 — BI-дашборд в Metabase (подключается вручную к `analytics`-витринам)
