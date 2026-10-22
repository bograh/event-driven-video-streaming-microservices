#!/usr/bin/env bash
# Starts the local stack and waits until long-running services are up.
set -euo pipefail
cd "$(dirname "$0")"
DC=(docker compose -f compose.yaml)
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka seaweedfs redis mailpit lgtm
"${DC[@]}" run --rm kafka-init
"${DC[@]}" run --rm seaweedfs-init
"${DC[@]}" up -d kafbat-ui
