#!/bin/sh
# One-shot: create buckets + a least-privilege application account (apps never use root creds).
set -eu
export MC_CONFIG_DIR=/tmp/.mc
mc alias set local "http://minio:9000" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for b in $BUCKETS; do mc mb --ignore-existing "local/$b"; done
mc version enable local/reference >/dev/null
mc admin policy create local agrosense-app /init/minio-app-policy.json
mc admin user add local "$APP_ACCESS_KEY" "$APP_SECRET_KEY"
mc admin policy attach local agrosense-app --user "$APP_ACCESS_KEY" 2>/dev/null || true
echo "minio-init: buckets [$BUCKETS] + user $APP_ACCESS_KEY ready"
