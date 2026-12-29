FROM flink:1.20.6-scala_2.12-java17
USER root
RUN sed -i 's|http://|https://|g' /etc/apt/sources.list \
    && apt-get -o Acquire::Retries=3 update \
    && apt-get -o Acquire::Retries=3 install -y --no-install-recommends python3-venv curl libgomp1 \
    && rm -rf /var/lib/apt/lists/*
# Debian Python >=3.9 is supported by the pinned, shared scikit-learn 1.6.1.
RUN python3 -c "import sys; assert sys.version_info >= (3, 9), f'Python >=3.9 required: {sys.version}'"
COPY flink/requirements-flink.txt /tmp/flink-requirements.txt
RUN python3 -m venv /opt/pyflink
ENV PATH="/opt/pyflink/bin:${PATH}"
RUN python -m pip install --no-cache-dir -r /tmp/flink-requirements.txt
RUN curl --fail --location --retry 3 \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    -o /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar
ENV PYTHONPATH=/opt/flink/usrlib
WORKDIR /opt/flink
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
USER flink
