# syntax=docker/dockerfile:1.7
# Build context: repository root.
FROM python:3.11.10-slim-bookworm AS builder
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY services/api/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt
COPY libs/agrosense /tmp/agrosense
RUN pip install --no-deps /tmp/agrosense

FROM python:3.11.10-slim-bookworm AS runtime
LABEL org.opencontainers.image.title="agrosense-api" \
      org.opencontainers.image.source="https://github.com/AizG237/agro_sense_ml"
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app/src \
    PROMETHEUS_MULTIPROC_DIR=/tmp/prom HOME=/tmp
RUN groupadd -g 10001 app && useradd -u 10001 -g app -M -s /usr/sbin/nologin app
COPY --from=builder /opt/venv /opt/venv
COPY services/api/src /app/src
COPY services/api/gunicorn.conf.py /app/gunicorn.conf.py
WORKDIR /app
USER 10001
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=3s --retries=5 --start-period=20s \
  CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:8000/health',timeout=2)" || exit 1
CMD ["gunicorn", "-c", "gunicorn.conf.py", "api.wsgi:app"]
