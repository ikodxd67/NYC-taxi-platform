# NYC Taxi — сквозная дата-платформа

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) · **Русский**

Пакетный пайплайн на публичном датасете **NYC TLC Yellow Taxi Trips**, который
за один запуск Airflow проходит весь цикл дата-инженерии: загрузка в data lake,
распределённая обработка в Spark, гейт качества данных, загрузка в хранилище и
витрины dbt с тестами и звезда для дашборда Power BI. Пайплайн работает в
Docker Compose, unit-тесты и dbt гоняются в GitHub Actions.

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
- **Звезда для BI:** `dim_date`, `dim_zone` (официальный справочник зон TLC),
  `dim_payment_type` и `fct_trips_hourly` с зерном «день × час × зона посадки
  × способ оплаты»: 8,8 млн поездок сжимаются в 370 тыс. строк, которые Power BI
  импортирует быстро. Храним только суммы, средние — меры DAX.
- **Тесты и CI:** pytest проверяет правила очистки Spark, DQ-гейт и
  идемпотентную загрузку (локальный Spark); в CI ещё `dbt build` на Postgres с
  фикстурой, включая сверку факта со staging по поездкам и выручке.
- **Spark на standalone-кластере:** задачи сабмитятся из Airflow через
  `SparkSubmitOperator` (client mode); dbt живёт в отдельном venv внутри образа
  Airflow, чтобы его пины не конфликтовали с Airflow.

## Дашборд

Power BI поверх звезды (`powerbi/NYCTaxi.pbip`), три месяца 2023 года:

![Дашборд Power BI: поездки, выручка, средний чек, доля чаевых, выручка по дням, способы оплаты, поездки по часам, выручка по зонам посадки](docs/powerbi-dashboard.png)

## Архитектура

```mermaid
flowchart LR
    TLC[NYC TLC<br/>Parquet] -->|ingest, по месяцу| BR[(S3, SeaweedFS<br/>bronze)]
    BR -->|Spark| SV[(S3, SeaweedFS<br/>silver)]
    SV --> DQ{Spark<br/>DQ-гейт}
    DQ -->|Spark JDBC| RAW[(PostgreSQL<br/>raw)]
    RAW -->|dbt| GOLD[(PostgreSQL<br/>analytics: витрины + звезда)]
    GOLD --> PBI[Power BI<br/>дашборд]
    AF[Airflow] -.-> TLC
```

DAG `nyc_taxi_pipeline`:

```
ingest (по таску на месяц) → spark_bronze_to_silver → dq_validate_silver
    → load_postgres → dbt_build
```

- **ingest** — качает parquet TLC в bronze (S3), идемпотентно;
- **spark_bronze_to_silver** — Spark чистит и типизирует bronze → silver
  (партиции по году/месяцу);
- **dq_validate_silver** — not-null и диапазоны ключевых полей, а также доля строк,
  отброшенных очисткой за месяц (bronze против silver, не больше 5 %); при нарушении
  падает и останавливает пайплайн;
- **load_postgres** — Spark грузит silver → Postgres `raw.yellow_trips` (JDBC);
- **dbt_build** — dbt грузит справочники TLC (seeds), строит витрины
  (`fct_daily_revenue`, `fct_hourly_demand`, `fct_zone_stats`) и звезду для BI
  (`dim_*`, `fct_trips_hourly`), прогоняет тесты.

### Цифры прогона (2023-01 … 2023-03, 2026-10-21)

| Шаг | Строк |
|---|---|
| bronze (сырые файлы TLC) | 9 384 487 |
| silver после очистки | 8 799 775 (≈6 % отсеяно: без пассажиров, кривые дистанция/сумма/длительность, чужие месяцы) |
| `raw.yellow_trips` в Postgres | 8 799 775 |
| `fct_trips_hourly` | 370 014 |
| dbt build | 37 из 37 шагов прошли |

**Исправлено после этого прогона:** фильтр `passenger_count between 1 and 8`
выбрасывал и поездки, где число пассажиров NULL. У Flex Fare TLC это поле не
заполняет, поэтому пропадали 216 402 настоящие поездки на $6,4 млн, а проверка
качества молчала: в ней стояло то же правило. Теперь поездка остаётся с
неизвестным числом пассажиров, а среднее считается только по известным. На тех
же трёх файлах исправленная очистка оставляет 9 016 177 поездок (отсеяно 3,9 %),
это 458 103 строки в зерне `fct_trips_hourly`. Таблица выше и скриншот дашборда —
из прогона до исправления.

## Стек

| Слой | Технология |
|------|-----------|
| Оркестрация | Apache Airflow |
| Data lake | SeaweedFS (S3 API) + Parquet |
| Обработка | Apache Spark 3.5 (PySpark), standalone-кластер |
| Хранилище | PostgreSQL 16 |
| Трансформации | dbt |
| Качество данных | Spark DQ-гейт (fail-fast) + тесты dbt |
| BI | Power BI (проект в `powerbi/`, текстовый формат `.pbip`) |
| Тесты / CI | pytest + GitHub Actions (pytest, dbt build на Postgres) |
| Инфраструктура | Docker Compose |

## Запуск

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
| SeaweedFS filer (просмотр озера) | http://localhost:8888 | — |
| Spark UI | http://localhost:8081 | — |

Запустить пайплайн: Airflow UI → DAG `nyc_taxi_pipeline` → Trigger.

Дашборд: открыть `powerbi/NYCTaxi.pbip` в Power BI Desktop, ввести логин
Postgres из `.env` (`localhost:5432`, база `taxi`) и нажать «Обновить».

Тесты (Java и PySpark есть в образе Airflow):

```bash
docker compose run --rm --no-deps -v "$PWD:/repo" -w /repo --entrypoint bash \
  airflow-scheduler -c "pip install -q pytest==8.3.3 && python -m pytest -q"
```

Подготовка окружения на Windows (WSL2, Docker Desktop) — в [SETUP.md](SETUP.md).

## Структура

```
docker-compose.yml      весь стек
.env.example            шаблон конфигурации
dags/                   DAG-и Airflow (ingest_taxi, nyc_taxi_pipeline)
spark/jobs/             PySpark-задачи (bronze→silver, DQ-гейт, silver→Postgres)
dbt/                    dbt-проект (seeds → staging → витрины + звезда для BI)
tests/                  pytest (очистка Spark, DQ-гейт, загрузка)
powerbi/                проект Power BI (модель в TMDL, отчёт в PBIR)
.github/workflows/      CI
data/                   локальный кеш (не в git)
```

## Чего здесь нет

- **Полная перезапись, а не инкремент:** каждый запуск переписывает выбранные
  месяцы и перезаливает `raw.yellow_trips`; SCD нет (измерения TLC не меняются).
- **Нет замеров.** Измеренных цифр производительности в проекте пока нет.

## Лицензия

[MIT](LICENSE)
