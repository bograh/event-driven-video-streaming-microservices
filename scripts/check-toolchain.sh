#!/usr/bin/env bash
# Verifies the local toolchain required by this repository (ADR-0039, ADR-0079).
set -uo pipefail
status=0
ok()   { printf 'OK    %s\n' "$1"; }
bad()  { printf 'FAIL  %s\n' "$1"; status=1; }

java_major=$(java -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -1)
[[ "${java_major:-0}" == "25" ]] && ok "java 25" || bad "java 25 required (found: ${java_major:-none})"

go_minor=$(go env GOVERSION 2>/dev/null | sed -n 's/^go1\.\([0-9]*\).*/\1/p')
[[ "${go_minor:-0}" -ge 26 ]] && ok "go >= 1.26" || bad "go >= 1.26 required (found: $(go env GOVERSION 2>/dev/null || echo none))"

docker compose version >/dev/null 2>&1 && ok "docker compose v2" || bad "docker compose v2 required"

buf_v=$(buf --version 2>/dev/null)
[[ "$buf_v" == "1.75.0" ]] && ok "buf 1.75.0" || bad "buf 1.75.0 required (found: ${buf_v:-none})"

pgg_v=$(protoc-gen-go --version 2>/dev/null | awk '{print $2}')
[[ "$pgg_v" == "v1.36.12" ]] && ok "protoc-gen-go v1.36.12" || bad "protoc-gen-go v1.36.12 required (found: ${pgg_v:-none})"

exit $status
