#!/usr/bin/env bash
# Lints, checks for breaking changes, regenerates Go code and fails if it is stale (ADR-0011, ADR-0079).
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root/contracts/proto"

buf lint

if git rev-parse --verify --quiet origin/main >/dev/null \
   && git cat-file -e origin/main:contracts/proto/buf.yaml 2>/dev/null; then
  buf breaking --against "$root/.git#ref=origin/main,subdir=contracts/proto"
else
  echo "buf breaking: no contracts on origin/main yet, skipping"
fi

buf generate

cd "$root"
if [[ -n "$(git status --porcelain -- contracts/go)" ]]; then
  git status --porcelain -- contracts/go
  echo "Generated Go code changed: commit the regenerated files in contracts/go" >&2
  exit 1
fi
echo "contracts OK"
