#!/usr/bin/env bash
# Starts the local stack and waits until long-running services are up.
set -euo pipefail
cd "$(dirname "$0")"
docker compose -f compose.yaml up -d --wait --wait-timeout 240 postgres
