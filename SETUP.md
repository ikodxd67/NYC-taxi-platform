# Подготовка окружения на Windows (один раз)

Airflow, Spark, SeaweedFS и Postgres работают в Docker-контейнерах, а Docker Desktop
на Windows требует WSL2. Ниже — шаги установки. Нужны **права администратора** и
**перезагрузка**.

## Шаг 1. Установить WSL2

1. Открой **PowerShell от имени администратора** (правый клик по «Пуск» →
   «Терминал (Администратор)» или «Windows PowerShell (Администратор)»).
2. Выполни:
   ```powershell
   wsl --install
   ```
   Это поставит WSL2 и Ubuntu по умолчанию.
3. **Перезагрузи компьютер.**
4. После перезагрузки Ubuntu может попросить придумать логин/пароль — можно задать
   любые (для Docker это не критично).

Проверка:
```powershell
wsl -l -v
```
Должна быть версия `2`.

## Шаг 2. Установить Docker Desktop

1. Скачай **Docker Desktop for Windows**: https://www.docker.com/products/docker-desktop/
2. При установке оставь включённой опцию **«Use WSL 2 instead of Hyper-V»**.
3. Запусти Docker Desktop, дождись статуса **«Engine running»** (зелёный значок кита).
4. В Settings → Resources убедись, что доступно хотя бы **6–8 GB RAM** для Docker
   (стек тяжёлый: Airflow + Spark + Postgres + SeaweedFS).

Проверка (в обычном PowerShell, не от админа):
```powershell
docker --version
docker compose version
```

## Шаг 3. Первый запуск стека

```powershell
cd "C:\Users\ikodxd\claude projexts\nyc-taxi-platform"
Copy-Item .env.example .env
docker compose build          # соберёт кастомный образ Airflow (~5-10 мин первый раз)
docker compose up -d          # поднимет все сервисы
docker compose ps             # статус: все должны стать healthy/running
```

Первый запуск долгий: качаются образы (несколько ГБ) и собирается Airflow.

Открой в браузере:
| Сервис | URL | Логин |
|--------|-----|-------|
| Airflow | http://localhost:8080 | admin / admin |
| SeaweedFS filer (озеро) | http://localhost:8888 | — |
| Spark UI | http://localhost:8081 | — |

## Если что-то пойдёт не так

Смотрим логи конкретного сервиса:
```powershell
docker compose logs airflow-webserver
docker compose logs postgres
```
Полностью пересоздать с нуля (сотрёт данные в volume-ах):
```powershell
docker compose down -v
docker compose up -d
```

## Шаг 4. Дашборд Power BI

1. Поставь **Power BI Desktop** (бесплатно, Microsoft Store).
2. После успешного запуска DAG открой `powerbi/NYCTaxi.pbip`.
3. На запрос учётных данных PostgreSQL (`localhost:5432`, база `taxi`) выбери
   «База данных» и введи `POSTGRES_USER` / `POSTGRES_PASSWORD` из `.env`.
4. Нажми «Обновить».
