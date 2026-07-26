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
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-postgres==1.8.2

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
