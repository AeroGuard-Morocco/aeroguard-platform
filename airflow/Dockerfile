# Local development only: standalone Airflow with Spark 3.5 for Iceberg jobs.
FROM apache/airflow:3.4.1-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
COPY --chown=airflow:0 requirements-iceberg-flink.txt /tmp/requirements-aeroguard.txt
# Preserve the Airflow version, avoid package resolver upgrading it accidentally.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" -r /tmp/requirements-aeroguard.txt \
    && python -c "from airflow.sdk import DAG; from airflow.providers.standard.operators.bash import BashOperator"
ENV PYTHONPATH=/opt/aeroguard \
    AEROGUARD_ROOT=/opt/aeroguard \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_MASTER="local[2]" \
    SPARK_DRIVER_MEMORY=3g
WORKDIR /opt/aeroguard
