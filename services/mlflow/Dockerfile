# syntax=docker/dockerfile:1.7
# MLflow tracking server + model registry. Backend store: Postgres; artifacts: S3/MinIO, proxied by the
# server (--serve-artifacts) so clients (training, API) never need object-store credentials.
FROM python:3.11.10-slim-bookworm AS builder
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY services/mlflow/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt

FROM python:3.11.10-slim-bookworm
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 HOME=/tmp
RUN groupadd -g 10001 app && useradd -u 10001 -g app -M -s /usr/sbin/nologin app
COPY --from=builder /opt/venv /opt/venv
USER 10001
EXPOSE 5000
HEALTHCHECK --interval=15s --timeout=5s --retries=10 --start-period=30s \
  CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:5000/health',timeout=3)" || exit 1
CMD ["mlflow", "server", "--host", "0.0.0.0", "--port", "5000", "--serve-artifacts", \
     "--artifacts-destination", "s3://mlflow/artifacts", "--workers", "2"]
