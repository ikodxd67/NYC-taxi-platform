# NYC Taxi — End-to-End Data Platform

Продакшн-подобный дата-пайплайн на публичном датасете **NYC TLC Yellow Taxi Trips**.
Показывает полный цикл дата-инженерии: оркестрация → data lake → распределённая обработка
→ warehouse → трансформации → качество данных → BI. Весь стек поднимается одной командой
`docker compose up`.

## Архитектура

```
┌──────────────┐   ┌─────────────────────────── Apache Airflow (оркестрация) ───────────────────────────┐
│  NYC TLC      │   │                                                                                     │
│  parquet      │──►│  ingest ──► spark_transform ──► GE_validate ──► load_postgres ──► dbt_build         │
│  (источник)   │   │     │              │                  │               │               │             │
└──────────────┘   └─────┼──────────────┼──────────────────┼───────────────┼───────────────┼─────────────┘
                         ▼              ▼                  ▼               ▼               ▼
                    ┌─────────┐   ┌─────────┐        ┌─────────┐   ┌───────────┐   ┌───────────┐
                    │ MinIO   │   │  Spark  │        │ Great   │   │ PostgreSQL│   │ PostgreSQL│
                    │ bronze/ │──►│ (silver)│───────►│ Expect. │   │  (raw)    │──►│ analytics │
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
| Качество данных | Great Expectations + dbt tests |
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
├── dags/                   # Airflow DAG-и
├── spark/jobs/             # PySpark задачи (bronze → silver)
├── dbt/                    # dbt-проект (staging → marts)
├── great_expectations/     # сьюты качества данных
├── scripts/                # helper-скрипты
└── data/                   # локальный кеш (не в git)
```

## Статус разработки

- [x] Phase 1 — каркас репозитория
- [x] Phase 2 — инфраструктура (docker-compose)
- [ ] Phase 3 — ingestion (bronze)
- [ ] Phase 4 — обработка Spark (silver)
- [ ] Phase 5 — warehouse + dbt (gold)
- [ ] Phase 6 — качество данных (Great Expectations)
- [ ] Phase 7 — оркестрация end-to-end
- [ ] Phase 8 — BI + документация
