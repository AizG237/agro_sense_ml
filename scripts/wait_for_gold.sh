#!/usr/bin/env bash
# Wait until the streaming job has caught up with the backfill and gold files exist.
set -euo pipefail
TIMEOUT=${TIMEOUT:-1800}
start=$(date +%s)
echo "waiting for the streaming job to drain Kafka and write gold windows (timeout ${TIMEOUT}s)..."
while true; do
  m=$(curl -fs http://localhost:9108/metrics || true)
  lag=$(echo "$m" | awk '/^agrosense_stream_kafka_offsets_behind_latest\{query="silver_sensors"\}/{print $2}')
  n7=$(docker compose run --rm --no-deps --entrypoint sh minio-init -c \
     'mc alias set l http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null; mc ls -r l/gold/features_7d 2>/dev/null | grep -c "\.parquet$" || true' 2>/dev/null | tail -1)
  n30=$(docker compose run --rm --no-deps --entrypoint sh minio-init -c \
     'mc alias set l http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null; mc ls -r l/gold/features_30d 2>/dev/null | grep -c "\.parquet$" || true' 2>/dev/null | tail -1)
  echo "  silver kafka lag=${lag:-?}  gold_7d files=${n7:-0}  gold_30d files=${n30:-0}"
  if [[ "${lag:-1}" == "0.0" && "${n7:-0}" -gt 0 && "${n30:-0}" -gt 0 ]]; then
    # one more trigger so the last watermark advance is flushed
    sleep 30; echo "gold ready"; exit 0
  fi
  (( $(date +%s) - start > TIMEOUT )) && { echo "timeout"; exit 1; }
  sleep 20
done
