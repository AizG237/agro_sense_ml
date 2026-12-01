#!/bin/sh
# One-shot: create topics (idempotent).
set -eu
B="--brokers redpanda:9092"
create() {
  if rpk topic describe "$1" $B >/dev/null 2>&1; then echo "topic $1 exists"; else rpk topic create "$1" -p "$2" -r 1 -c retention.ms="$3" -c compression.type=producer $B; fi
}
create sensors.raw 6 604800000
create satellite.ndvi 1 2592000000
rpk topic list $B
