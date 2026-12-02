# syntax=docker/dockerfile:1.7
# Build context: repository root. "base" = services/spark-base (compose additional_contexts,
# or `--build-context base=docker-image://agrosense/spark-base:dev` with plain docker build).
FROM base AS runtime
COPY --chown=spark:spark services/streaming/src /app/src
ENV PYTHONPATH=/app/src:$PYTHONPATH
EXPOSE 4040 9108
HEALTHCHECK --interval=20s --timeout=5s --start-period=90s --retries=6 \
  CMD curl -fs http://localhost:9108/metrics >/dev/null || exit 1
USER spark
CMD ["python3", "-m", "streaming.app"]
