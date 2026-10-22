#!/usr/bin/env bash
# Smoke checks for the local stack. Usage: ./smoke-test.sh [component...]
set -euo pipefail
cd "$(dirname "$0")"
DC=(docker compose -f compose.yaml)

pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1" >&2; exit 1; }
# retry <attempts> <sleep-seconds> <command...>
retry() { local n=$1 s=$2; shift 2; for ((i=1; i<=n; i++)); do "$@" && return 0; sleep "$s"; done; return 1; }

SERVICE_DATABASES=(identity video media engagement notification analytics)

check_postgres() {
  for db in "${SERVICE_DATABASES[@]}"; do
    out=$("${DC[@]}" exec -T -e PGPASSWORD="$db" postgres psql -h localhost -U "$db" -d "$db" -tAc 'select 1' 2>&1) \
      || fail "postgres: user $db cannot connect to database $db: $out"
    [[ "$out" == "1" ]] || fail "postgres: unexpected output for $db: $out"
  done
  if "${DC[@]}" exec -T -e PGPASSWORD=video postgres psql -h localhost -U video -d identity -tAc 'select 1' >/dev/null 2>&1; then
    fail "postgres: user video must not be able to connect to database identity"
  fi
  pass postgres
}

if [[ $# -eq 0 ]]; then set -- postgres; fi
for component in "$@"; do "check_${component}"; done
