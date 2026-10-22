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

KAFKA_BIN=/opt/kafka/bin
check_kafka() {
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server kafka:9092 --describe --topic smoke.raw.v1 \
    | grep 'PartitionCount: 3' >/dev/null || fail "kafka: topic smoke.raw.v1 missing or not 3 partitions"
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server kafka:9092 --entity-type brokers --entity-name 1 --describe --all \
    | grep 'auto.create.topics.enable=false' >/dev/null || fail "kafka: auto topic creation must be disabled"
  local msg="smoke-$(date +%s%N)"
  echo "k1:$msg" | "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-console-producer.sh" --bootstrap-server kafka:9092 \
    --topic smoke.raw.v1 --property parse.key=true --property key.separator=: >/dev/null
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server kafka:9092 \
    --topic smoke.raw.v1 --from-beginning --timeout-ms 15000 2>/dev/null | grep "$msg" >/dev/null \
    || fail "kafka: produced message not consumed"
  pass kafka
}

AWS=("${DC[@]}" run --rm -T --no-deps --entrypoint aws seaweedfs-init --endpoint-url http://seaweedfs:8333)
check_seaweedfs() {
  local buckets
  buckets=$("${AWS[@]}" s3api list-buckets --query 'Buckets[].Name' --output text 2>&1) || fail "seaweedfs: list-buckets failed: $buckets"
  for b in uploads media; do grep -qw "$b" <<<"$buckets" || fail "seaweedfs: bucket $b missing (have: $buckets)"; done
  local key="smoke/$(date +%s%N)"
  "${DC[@]}" run --rm -T --no-deps --entrypoint sh seaweedfs-init -c \
    "echo hello > /tmp/f && aws --endpoint-url http://seaweedfs:8333 s3 cp /tmp/f s3://media/$key >/dev/null && aws --endpoint-url http://seaweedfs:8333 s3 cp s3://media/$key - " \
    | grep -x hello >/dev/null || fail "seaweedfs: put/get round trip failed"
  "${AWS[@]}" s3 rm "s3://media/$key" >/dev/null
  pass seaweedfs
}

if [[ $# -eq 0 ]]; then set -- postgres kafka seaweedfs; fi
for component in "$@"; do "check_${component}"; done
