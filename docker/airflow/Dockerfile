# Кастомный образ Airflow: базовый + Java (для spark-submit) + доп. провайдеры.
FROM apache/airflow:2.10.5-python3.11

USER root
# Java нужна, чтобы Airflow мог сабмитить задачи в Spark через SparkSubmitOperator.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# dbt ставим в отдельный venv: у него жёсткие пины (jinja2, click, agate),
# которые конфликтуют с зависимостями Airflow. Изоляция venv-ом снимает конфликт;
# DAG вызывает его по полному пути /opt/dbt-venv/bin/dbt.
# dbt-core пиним явно: dbt-postgres 1.8.2 его не ограничивает сверху, и в 2026-10
# pip притягивал dbt-core 2.0.0rc9, где адаптер postgres «not yet supported».
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.8.9 dbt-postgres==1.8.2

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
