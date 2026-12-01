#!/bin/sh
# Download Maven artifacts listed in $1 into $2 and verify their SHA-1; retries with backoff
# (Maven Central rate-limits shared egress IPs).
set -eu
list=$1; dest=$2; repo=${3:-https://repo1.maven.org/maven2}
mkdir -p "$dest"; cd "$dest"
while read -r p; do
  [ -z "$p" ] && continue
  f=$(basename "$p"); ok=0
  for i in 1 2 3 4 5 6; do
    if wget -q "$repo/$p" -O "$f" && wget -q "$repo/$p.sha1" -O "$f.sha1" \
       && echo "$(cut -c1-40 "$f.sha1")  $f" | sha1sum -c - >/dev/null 2>&1; then
      ok=1; rm -f "$f.sha1"; echo "OK $f"; break
    fi
    echo "retry $i for $f"; sleep $((i * 5))
  done
  [ "$ok" = 1 ] || { echo "FAILED $f" >&2; exit 1; }
done < "$list"
