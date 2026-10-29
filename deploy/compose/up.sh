#!/usr/bin/env bash
# Starts the local stack and waits until long-running services are up.
# --apps also builds and starts identity, video, transcoder, thumbnailer and gateway (ADR-0108).
set -euo pipefail
cd "$(dirname "$0")"
APPS=0
for arg in "$@"; do
  case "$arg" in
    --apps) APPS=1 ;;
    *) echo "usage: $0 [--apps]" >&2; exit 2 ;;
  esac
done
DC=(docker compose -f compose.yaml)
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka seaweedfs redis mailpit lgtm
"${DC[@]}" run --rm kafka-init
"${DC[@]}" run --rm seaweedfs-init
"${DC[@]}" up -d kafbat-ui
if (( APPS )); then
  # After topics and buckets exist: the services expect both at startup.
  "${DC[@]}" --profile apps up -d --build --wait --wait-timeout 600 identity video transcoder thumbnailer gateway
fi
