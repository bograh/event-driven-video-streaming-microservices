#!/bin/sh
# Creates every topic listed in topics.conf (ADR-0078). Idempotent.
set -eu
BIN=/opt/kafka/bin
grep -v '^[[:space:]]*#' /provision/topics.conf | grep -v '^[[:space:]]*$' | while read -r name partitions configs; do
  set --
  if [ -n "${configs:-}" ] && [ "$configs" != "-" ]; then
    for kv in $(echo "$configs" | tr ',' ' '); do set -- "$@" --config "$kv"; done
  fi
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 "$@"
done
echo "topics provisioned"
