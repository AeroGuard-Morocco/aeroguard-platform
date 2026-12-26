FROM flink:1.20.6-scala_2.12-java17
USER root
RUN apt-get update -y && apt-get install -y python3 python3-pip python3-dev curl && rm -rf /var/lib/apt/lists/*
# Debian Python >=3.9 is supported by the pinned, shared scikit-learn 1.6.1.
RUN python3 -c "import sys; assert sys.version_info >= (3, 9), f'Python >=3.9 required: {sys.version}'"
COPY flink/requirements-flink.txt /tmp/flink-requirements.txt
RUN python3 -m pip install --no-cache-dir --break-system-packages -r /tmp/flink-requirements.txt
RUN curl --fail --location --retry 3 \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    -o /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar
ENV PYTHONPATH=/opt/flink/usrlib
WORKDIR /opt/flink
USER flink
