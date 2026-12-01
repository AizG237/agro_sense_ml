# syntax=docker/dockerfile:1.7
# Batch training job on the shared Spark runtime. Build context: repository root.
FROM base AS deps
USER root
COPY services/training/requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir --prefix=/opt/mldeps -r /tmp/requirements.txt

FROM base
COPY --from=deps /opt/mldeps /opt/mldeps
COPY services/training/src /app/src
ENV PYTHONPATH=/app/src:/opt/mldeps/local/lib/python3.10/dist-packages:${PYTHONPATH} \
    PATH=/opt/mldeps/local/bin:${PATH}
USER spark
CMD ["python3", "-m", "training.app"]
