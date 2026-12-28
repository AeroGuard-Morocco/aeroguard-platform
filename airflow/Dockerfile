# Local development only: standalone Airflow with Spark 3.5 for Iceberg jobs.
# Reuse the project's Java 17 runtime. Debian Trixie no longer ships the JRE 17 package.
FROM flink:1.20.6-scala_2.12-java17 AS java17
FROM apache/airflow:3.4.1-python3.11
COPY --from=java17 /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
USER airflow
RUN "$JAVA_HOME/bin/java" -version
COPY --chown=airflow:0 requirements-iceberg-flink.txt /tmp/requirements-aeroguard.txt
# Preserve the Airflow version, avoid package resolver upgrading it accidentally.
RUN --mount=type=cache,target=/tmp/.cache/pip,uid=50000 \
    pip install "apache-airflow==3.4.1" -r /tmp/requirements-aeroguard.txt \
    && pip check \
    && python -c "from airflow.sdk import DAG; from airflow.providers.standard.operators.bash import BashOperator"
ENV PYTHONPATH=/opt/aeroguard \
    AEROGUARD_ROOT=/opt/aeroguard \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_MASTER="local[2]" \
    SPARK_DRIVER_MEMORY=3g
WORKDIR /opt/aeroguard
