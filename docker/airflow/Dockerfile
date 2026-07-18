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

USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
