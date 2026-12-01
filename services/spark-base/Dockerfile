# syntax=docker/dockerfile:1.7
# Shared runtime for streaming / training / api: official Apache Spark image (not Bitnami),
# Kafka + S3A connectors downloaded and checksum-verified at BUILD time (no --packages at runtime).
# Build context: repository root.
ARG SPARK_IMAGE=apache/spark:3.5.6-scala2.12-java17-python3-ubuntu

FROM ${SPARK_IMAGE} AS jars
USER root
ARG MAVEN=https://repo1.maven.org/maven2
COPY services/spark-base/jars.txt /tmp/jars.txt
# Optional corporate/egress CA (BuildKit secret "extra_ca"); no-op when not provided.
RUN --mount=type=secret,id=extra_ca,required=false \
    if [ -s /run/secrets/extra_ca ]; then cp /run/secrets/extra_ca /usr/local/share/ca-certificates/extra.crt && update-ca-certificates >/dev/null; fi
COPY services/spark-base/fetch_jars.sh /tmp/fetch_jars.sh
RUN sh /tmp/fetch_jars.sh /tmp/jars.txt /jars "$MAVEN"

FROM ${SPARK_IMAGE} AS pydeps
USER root
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY services/spark-base/requirements.txt /tmp/requirements.txt
RUN pip3 install --prefix=/opt/pydeps -r /tmp/requirements.txt

FROM ${SPARK_IMAGE} AS runtime
USER root
COPY --from=jars /jars/ /opt/spark/jars/
COPY --from=pydeps /opt/pydeps /opt/pydeps
COPY libs/agrosense/src /opt/agrosense
ENV PYTHONPATH=/opt/agrosense:/opt/pydeps/local/lib/python3.10/dist-packages:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PATH=/opt/pydeps/local/bin:/opt/spark/bin:$PATH \
    PYSPARK_PYTHON=python3 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    SPARK_HOME=/opt/spark HOME=/tmp
RUN mkdir -p /app /tmp/spark && chown -R spark:spark /app /tmp/spark
WORKDIR /app
USER spark
