# Phase 0a — Local Stack, Contracts, CI and Compatibility Spikes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the local Docker Compose infrastructure, the Protobuf contracts pipeline (Java jar and Go module), the CI skeleton, and two de-risking spikes: SeaweedFS S3 compatibility, and Java/Go murmur2 partition agreement.

**Architecture:** Everything runs under one Compose project (`streaming`) in `deploy/compose/`. Topics come from a manifest via a one-shot init container, with auto-creation disabled. Contracts live in `contracts/proto`. Go code is generated with `buf` and committed; Java code is generated at Maven build time. Each piece is verified by a smoke check in `deploy/compose/smoke-test.sh` or by a test suite (JUnit or `go test`) using Testcontainers.

**Tech Stack:** Docker Compose; apache/kafka 4.4.0 (KRaft); PostgreSQL 18; Redis 8; SeaweedFS 4.48; Mailpit; Grafana otel-lgtm; Kafbat UI; buf 1.75.0; protobuf 4.36.2 / protobuf-go 1.36.12; Java 25 + Maven 3.10.0; Go 1.26; franz-go 1.22.2; kafka-clients 4.4.0; AWS SDK for Java 2.57.2 / for Go v2; Testcontainers (Java 2.0.5, Go 0.44.0); JUnit 6.1.3; GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md` (phase 0). Phase 0 is split into three plans: **0a** (this plan); **0b**, the Java messaging library `libs/java/messaging` (ADR-0073); and **0c**, the Go messaging library `libs/go/messaging` (ADR-0073).

## Global Constraints

- Java 25, Spring Boot 4.1.x (not used in this plan), Go 1.26 declared in every `go.mod` (`go 1.26`) — ADR-0039.
- Maven builds: standalone `pom.xml` per project, each with its own Maven Wrapper (`mvnw`, Maven 3.10.0); no aggregator POM — ADR-0040.
- No shared code between projects except `contracts/` and (later) `libs/` — ADR-0012, ADR-0073.
- Topic names: lowercase kebab-case segments, `<owning-service>.<event>.v<major>`; topics only from `deploy/compose/kafka/topics.conf`; `auto.create.topics.enable=false` — ADR-0054, ADR-0078.
- Local Kafka defaults: event topics 3 partitions, RF 1, `retention.ms=604800000` (7 days) — ADR-0078.
- Buckets: `uploads` and `media` — ADR-0077.
- Postgres: one logical database and one user per service: `identity`, `video`, `media`, `engagement`, `notification`, `analytics` — ADR-0022.
- Proto packages `streaming.<area>.v1`; `java_package` `com.bograh.streaming.contracts.<area>.v1`; Go module `github.com/bograh/event-driven-video-streaming-microservices/contracts/go`; Java artifact `com.bograh.streaming:contracts:0.1.0-SNAPSHOT` — ADR-0079.
- Infra ports are published on `127.0.0.1` only (services stay internal, ADR-0017).
- S3 access only through the AWS SDKs, path-style, with checksum calculation/validation `WHEN_REQUIRED` (non-AWS store compatibility) — ADR-0008.
- Commit after every task. Messages use Conventional Commits (`feat:`, `test:`, `ci:`, `docs:`, `chore:`).

---

## File Structure

```
.gitignore                                         # build outputs, IDE files
README.md                                          # quickstart (Task 13)
scripts/check-toolchain.sh                         # verifies local tool versions (Task 1)
deploy/compose/
  compose.yaml                                     # the whole local stack (Tasks 2–5, 8)
  up.sh                                            # start stack + run one-shot inits (Task 2+)
  smoke-test.sh                                    # per-component smoke checks (Tasks 2–5, 8)
  README.md                                        # ports, credentials, commands (Task 13)
  postgres/init/01-service-databases.sh            # DB + user per service (Task 2)
  kafka/topics.conf                                # topic manifest (Task 3)
  kafka/create-topics.sh                           # provisions the manifest (Task 3)
  seaweedfs/s3.json                                # S3 identities (Task 4)
  kafbat/config.yml                                # Kafbat cluster + Protobuf serde (Task 8)
contracts/
  check.sh                                         # buf lint, breaking, generate, diff (Task 6)
  proto/buf.yaml, proto/buf.gen.yaml               # buf config (Task 6)
  proto/streaming/platform/v1/probe.proto          # smoke-test message (Task 6)
  go/go.mod, go/go.sum                             # Go contracts module (Task 6)
  go/streaming/platform/v1/probe.pb.go             # generated, committed (Task 6)
  go/streaming/platform/v1/probe_test.go           # (Task 6)
  java/pom.xml, java/mvnw*, java/.mvn/             # Java contracts jar (Task 7)
  java/src/test/java/com/bograh/streaming/contracts/platform/v1/ProbeTest.java
tests/partitioning/
  golden.tsv                                       # key → partition reference data (Task 9)
  java/pom.xml, java/mvnw*, java/.mvn/, java/src/test/java/.../PartitionGoldenTest.java
  go/go.mod, go/go.sum, go/partition_test.go
spikes/seaweedfs/
  java/pom.xml, java/mvnw*, java/.mvn/, java/src/test/java/.../SeaweedFsS3CompatibilityTest.java  (Task 10)
  go/go.mod, go/go.sum, go/s3_compat_test.go       # (Task 11)
  FINDINGS.md                                      # (Task 13)
.github/actions/setup-java25/action.yml            # (Task 12)
.github/actions/setup-go126/action.yml             # (Task 12)
.github/workflows/contracts.yml, compose.yml, partitioning.yml, seaweedfs-spike.yml   # (Task 12)
```

---

### Task 1: Toolchain check and repository hygiene

**Files:**
- Create: `scripts/check-toolchain.sh`
- Create: `.gitignore`

**Interfaces:**
- Produces: `scripts/check-toolchain.sh`, which exits 0 when Java 25, Go ≥ 1.26, Docker Compose v2, `buf` 1.75.0 and `protoc-gen-go` v1.36.12 are present. Later tasks assume these tools.

- [ ] **Step 1: Write the check script (the "test")**

`scripts/check-toolchain.sh`:

```bash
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
```

Run: `chmod +x scripts/check-toolchain.sh`

- [ ] **Step 2: Run it and observe what fails**

Run: `scripts/check-toolchain.sh`
Expected: `FAIL` lines for anything missing. On a fresh machine that's typically `java 25` (if JDK 21 is installed), `buf` and `protoc-gen-go`. The exit code is 1.

- [ ] **Step 3: Install the missing tools**

```bash
# Java 25 (Temurin) via SDKMAN — https://sdkman.io
sdk install java 25.0.4-tem && sdk use java 25.0.4-tem
# buf and protoc-gen-go, pinned
go install github.com/bufbuild/buf/cmd/buf@v1.75.0
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
# make sure $(go env GOPATH)/bin is on PATH
```

- [ ] **Step 4: Re-run until everything passes**

Run: `scripts/check-toolchain.sh`
Expected: five `OK` lines, exit code 0.

- [ ] **Step 5: Add `.gitignore`**

```gitignore
# Build outputs
target/
*.class
/bin/
# IDEs
.idea/
*.iml
.vscode/
# OS
.DS_Store
# Local env overrides
deploy/compose/.env.local
```

- [ ] **Step 6: Commit**

```bash
git add scripts/check-toolchain.sh .gitignore
git commit -m "chore: add toolchain check and gitignore"
```

---

### Task 2: Compose skeleton and PostgreSQL with one database per service

**Files:**
- Create: `deploy/compose/compose.yaml`
- Create: `deploy/compose/up.sh`
- Create: `deploy/compose/smoke-test.sh`
- Create: `deploy/compose/postgres/init/01-service-databases.sh`

**Interfaces:**
- Produces: Compose project `streaming` (network `streaming_default`); service `postgres` at `postgres:5432` (host `127.0.0.1:5432`), with user/database/password `<name>`/`<name>`/`<name>` for each service name. `smoke-test.sh [component...]` runs `check_<component>` functions. `up.sh` starts the stack.

- [ ] **Step 1: Write the smoke-test harness with the Postgres check**

`deploy/compose/smoke-test.sh`:

```bash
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
```

Run: `chmod +x deploy/compose/smoke-test.sh`

- [ ] **Step 2: Run it to verify it fails**

Run: `deploy/compose/smoke-test.sh postgres`
Expected: FAIL. Compose reports that `compose.yaml` is not found, or there is no service `postgres`.

- [ ] **Step 3: Write the init script**

`deploy/compose/postgres/init/01-service-databases.sh`:

```sh
#!/bin/sh
# Creates one database and one login role per service (ADR-0022).
# Dev-only credentials: user = password = database name.
set -eu
for db in $SERVICE_DATABASES; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE ROLE "$db" LOGIN PASSWORD '$db';
CREATE DATABASE "$db" OWNER "$db";
REVOKE ALL ON DATABASE "$db" FROM PUBLIC;
SQL
done
```

Run: `chmod +x deploy/compose/postgres/init/01-service-databases.sh`

- [ ] **Step 4: Write `compose.yaml` with Postgres**

`deploy/compose/compose.yaml`:

```yaml
name: streaming

services:
  postgres:
    image: postgres:18.6-alpine
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      SERVICE_DATABASES: identity video media engagement notification analytics
    ports:
      - "127.0.0.1:5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql
      - ./postgres/init:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 3s
      retries: 30

volumes:
  postgres-data:
```

(PostgreSQL 18 images store data under `/var/lib/postgresql`, not `/var/lib/postgresql/data`.)

- [ ] **Step 5: Write `up.sh`**

`deploy/compose/up.sh`:

```bash
#!/usr/bin/env bash
# Starts the local stack and waits until long-running services are up.
set -euo pipefail
cd "$(dirname "$0")"
docker compose -f compose.yaml up -d --wait --wait-timeout 240 postgres
```

Run: `chmod +x deploy/compose/up.sh`

- [ ] **Step 6: Start it and run the smoke test**

Run: `deploy/compose/up.sh && deploy/compose/smoke-test.sh postgres`
Expected: `PASS  postgres`

- [ ] **Step 7: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): postgres with one database and user per service"
```

---

### Task 3: Kafka (KRaft) and topic provisioning from a manifest

**Files:**
- Modify: `deploy/compose/compose.yaml` (add `kafka`, `kafka-init`)
- Create: `deploy/compose/kafka/topics.conf`
- Create: `deploy/compose/kafka/create-topics.sh`
- Modify: `deploy/compose/up.sh`
- Modify: `deploy/compose/smoke-test.sh` (add `check_kafka`)

**Interfaces:**
- Produces: broker at `kafka:9092` (internal) and `localhost:29092` (host); topics `smoke.raw.v1` and `smoke.probe.v1` (3 partitions each, 7-day retention). Later phases add lines to `topics.conf` in the form `<name> <partitions> <k=v,k=v | ->`.

- [ ] **Step 1: Add the failing Kafka check**

Insert this function into `deploy/compose/smoke-test.sh` above the `if [[ $# -eq 0 ]]` line:

```bash
KAFKA_BIN=/opt/kafka/bin
check_kafka() {
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server kafka:9092 --describe --topic smoke.raw.v1 \
    | grep -q 'PartitionCount: 3' || fail "kafka: topic smoke.raw.v1 missing or not 3 partitions"
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server kafka:9092 --entity-type brokers --entity-name 1 --describe --all \
    | grep -q 'auto.create.topics.enable=false' || fail "kafka: auto topic creation must be disabled"
  local msg="smoke-$(date +%s%N)"
  echo "k1:$msg" | "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-console-producer.sh" --bootstrap-server kafka:9092 \
    --topic smoke.raw.v1 --property parse.key=true --property key.separator=: >/dev/null
  "${DC[@]}" exec -T kafka "$KAFKA_BIN/kafka-console-consumer.sh" --bootstrap-server kafka:9092 \
    --topic smoke.raw.v1 --from-beginning --timeout-ms 15000 2>/dev/null | grep -q "$msg" \
    || fail "kafka: produced message not consumed"
  pass kafka
}
```

Change the default component list line to:

```bash
if [[ $# -eq 0 ]]; then set -- postgres kafka; fi
```

Run: `deploy/compose/smoke-test.sh kafka`
Expected: FAIL (`service "kafka" is not running` or the topic is missing).

- [ ] **Step 2: Write the topic manifest**

`deploy/compose/kafka/topics.conf`:

```
# Topic manifest (ADR-0078). One topic per line:
#   <name> <partitions> <config k=v pairs, comma-separated, or ->
# Each phase adds its topics here. Replication factor is 1 locally.
smoke.raw.v1     3  retention.ms=604800000
smoke.probe.v1   3  retention.ms=604800000
```

- [ ] **Step 3: Write the provisioning script (POSIX sh; the image may lack bash)**

`deploy/compose/kafka/create-topics.sh`:

```sh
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
```

Run: `chmod +x deploy/compose/kafka/create-topics.sh`

- [ ] **Step 4: Add Kafka services to `compose.yaml`**

Add under `services:`:

```yaml
  kafka:
    image: apache/kafka:4.4.0
    hostname: kafka
    ports:
      - "127.0.0.1:29092:29092"
    environment:
      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 >/dev/null 2>&1"]
      interval: 10s
      timeout: 10s
      retries: 20
      start_period: 20s

  kafka-init:
    image: apache/kafka:4.4.0
    depends_on:
      kafka:
        condition: service_healthy
    environment:
      BOOTSTRAP: kafka:9092
    volumes:
      - ./kafka:/provision:ro
    entrypoint: ["/bin/sh", "/provision/create-topics.sh"]
    restart: "no"
```

Kafka data is intentionally not persisted locally; `docker compose down` resets it.

- [ ] **Step 5: Run the init from `up.sh`**

Replace the body of `deploy/compose/up.sh` after `cd` with:

```bash
DC=(docker compose -f compose.yaml)
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka
"${DC[@]}" run --rm kafka-init
```

- [ ] **Step 6: Run and verify**

Run: `deploy/compose/up.sh && deploy/compose/smoke-test.sh`
Expected: `topics provisioned`, then `PASS  postgres` and `PASS  kafka`.

- [ ] **Step 7: Verify idempotency**

Run: `docker compose -f deploy/compose/compose.yaml run --rm kafka-init`
Expected: exits 0 and prints `topics provisioned`; no "already exists" error.

- [ ] **Step 8: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): kafka kraft broker with manifest-driven topic provisioning"
```

---

### Task 4: SeaweedFS (S3 API) with `uploads` and `media` buckets

**Files:**
- Create: `deploy/compose/seaweedfs/s3.json`
- Modify: `deploy/compose/compose.yaml` (add `seaweedfs`, `seaweedfs-init`)
- Modify: `deploy/compose/up.sh`, `deploy/compose/smoke-test.sh`

**Interfaces:**
- Produces: S3 endpoint `http://seaweedfs:8333` (host `http://127.0.0.1:8333`), with access key `devaccesskey` and secret `devsecretkey`, region `us-east-1`, path-style; buckets `uploads` and `media`. `s3.json` is reused by the spikes (Tasks 10–11).

- [ ] **Step 1: Add the failing check**

Add to `smoke-test.sh`:

```bash
AWS=("${DC[@]}" run --rm -T --no-deps --entrypoint aws seaweedfs-init --endpoint-url http://seaweedfs:8333)
check_seaweedfs() {
  local buckets
  buckets=$("${AWS[@]}" s3api list-buckets --query 'Buckets[].Name' --output text 2>&1) || fail "seaweedfs: list-buckets failed: $buckets"
  for b in uploads media; do grep -qw "$b" <<<"$buckets" || fail "seaweedfs: bucket $b missing (have: $buckets)"; done
  local key="smoke/$(date +%s%N)"
  "${DC[@]}" run --rm -T --no-deps --entrypoint sh seaweedfs-init -c \
    "echo hello > /tmp/f && aws --endpoint-url http://seaweedfs:8333 s3 cp /tmp/f s3://media/$key >/dev/null && aws --endpoint-url http://seaweedfs:8333 s3 cp s3://media/$key - " \
    | grep -qx hello || fail "seaweedfs: put/get round trip failed"
  "${AWS[@]}" s3 rm "s3://media/$key" >/dev/null
  pass seaweedfs
}
```

Set the default list to `postgres kafka seaweedfs`.
Run: `deploy/compose/smoke-test.sh seaweedfs`
Expected: FAIL (`no such service: seaweedfs-init`).

- [ ] **Step 2: Write the S3 identities file**

`deploy/compose/seaweedfs/s3.json`:

```json
{
  "identities": [
    {
      "name": "dev",
      "credentials": [{ "accessKey": "devaccesskey", "secretKey": "devsecretkey" }],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]
    }
  ]
}
```

- [ ] **Step 3: Add the services**

```yaml
  seaweedfs:
    image: chrislusf/seaweedfs:4.48
    command: ["server", "-dir=/data", "-s3", "-s3.port=8333", "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=1024"]
    ports:
      - "127.0.0.1:8333:8333"
    volumes:
      - seaweedfs-data:/data
      - ./seaweedfs/s3.json:/etc/seaweedfs/s3.json:ro
    healthcheck:
      # Any HTTP response (403 for an unsigned request) means the S3 gateway is up.
      test: ["CMD-SHELL", "wget -q -S -O /dev/null http://localhost:8333/ 2>&1 | grep -q 'HTTP/'"]
      interval: 5s
      timeout: 5s
      retries: 40
      start_period: 10s

  seaweedfs-init:
    image: amazon/aws-cli:2.38.4
    depends_on:
      seaweedfs:
        condition: service_healthy
    environment:
      AWS_ACCESS_KEY_ID: devaccesskey
      AWS_SECRET_ACCESS_KEY: devsecretkey
      AWS_DEFAULT_REGION: us-east-1
      AWS_REQUEST_CHECKSUM_CALCULATION: when_required
      AWS_RESPONSE_CHECKSUM_VALIDATION: when_required
    entrypoint: ["/bin/sh", "-c"]
    command:
      - |
        for i in $$(seq 1 30); do
          aws --endpoint-url http://seaweedfs:8333 s3api list-buckets >/dev/null 2>&1 && break
          sleep 2
        done
        for b in uploads media; do
          aws --endpoint-url http://seaweedfs:8333 s3api head-bucket --bucket "$$b" 2>/dev/null \
            || aws --endpoint-url http://seaweedfs:8333 s3 mb "s3://$$b"
        done
        echo "buckets provisioned"
    restart: "no"
```

Add `seaweedfs-data:` under `volumes:`.

- [ ] **Step 4: Update `up.sh`**

```bash
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka seaweedfs
"${DC[@]}" run --rm kafka-init
"${DC[@]}" run --rm seaweedfs-init
```

- [ ] **Step 5: Run and verify**

Run: `deploy/compose/up.sh && deploy/compose/smoke-test.sh`
Expected: `buckets provisioned`; `PASS` for postgres, kafka and seaweedfs.

- [ ] **Step 6: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): seaweedfs s3 gateway with uploads and media buckets"
```

---

### Task 5: Redis, Mailpit and the Grafana LGTM stack

**Files:**
- Modify: `deploy/compose/compose.yaml`, `deploy/compose/up.sh`, `deploy/compose/smoke-test.sh`

**Interfaces:**
- Produces: Redis at `redis:6379`; SMTP at `mailpit:1025` (host `127.0.0.1:1025`), Mailpit UI and API at `127.0.0.1:8025`; Grafana at `127.0.0.1:3000`; OTLP at `lgtm:4317` (gRPC) and `lgtm:4318` (HTTP).

- [ ] **Step 1: Add the failing checks**

```bash
check_redis() {
  [[ "$("${DC[@]}" exec -T redis redis-cli ping)" == "PONG" ]] || fail "redis: no PONG"
  pass redis
}

check_mailpit() {
  local subject="smoke-$(date +%s%N)"
  printf 'From: smoke@local.test\r\nTo: user@local.test\r\nSubject: %s\r\n\r\nhello\r\n' "$subject" > /tmp/smoke-mail.txt
  retry 15 2 curl -s --url smtp://127.0.0.1:1025 --mail-from smoke@local.test --mail-rcpt user@local.test -T /tmp/smoke-mail.txt \
    || fail "mailpit: SMTP send failed"
  retry 10 1 sh -c "curl -s 'http://127.0.0.1:8025/api/v1/search?query=subject:$subject' | grep -q '$subject'" \
    || fail "mailpit: message not found via API"
  pass mailpit
}

check_lgtm() {
  retry 60 2 curl -sf http://127.0.0.1:3000/api/health >/dev/null || fail "lgtm: grafana not healthy"
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:4318/v1/traces \
    -H 'Content-Type: application/json' -d '{"resourceSpans":[]}')
  [[ "$code" == "200" ]] || fail "lgtm: OTLP/HTTP endpoint returned $code"
  pass lgtm
}
```

Set the default list to `postgres kafka seaweedfs redis mailpit lgtm`.
Run: `deploy/compose/smoke-test.sh redis mailpit lgtm`
Expected: FAIL at `redis`.

- [ ] **Step 2: Add the services**

```yaml
  redis:
    image: redis:8.10.2-alpine
    ports:
      - "127.0.0.1:6379:6379"
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 20

  mailpit:
    image: axllent/mailpit:v1.31.6
    ports:
      - "127.0.0.1:1025:1025"
      - "127.0.0.1:8025:8025"

  lgtm:
    image: grafana/otel-lgtm:0.37.0
    ports:
      - "127.0.0.1:3000:3000"
      - "127.0.0.1:4317:4317"
      - "127.0.0.1:4318:4318"
```

- [ ] **Step 3: Update `up.sh`**

```bash
"${DC[@]}" up -d --wait --wait-timeout 240 postgres kafka seaweedfs redis mailpit lgtm
```

(Keep the two `run --rm` init lines after it.)

- [ ] **Step 4: Run and verify**

Run: `deploy/compose/up.sh && deploy/compose/smoke-test.sh`
Expected: six `PASS` lines. The LGTM container can take about a minute on first start; the check retries.

- [ ] **Step 5: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): redis, mailpit and grafana otel-lgtm"
```

---

### Task 6: Protobuf contracts with buf, and the Go contracts module

**Files:**
- Create: `contracts/proto/buf.yaml`, `contracts/proto/buf.gen.yaml`
- Create: `contracts/proto/streaming/platform/v1/probe.proto`
- Create: `contracts/check.sh`
- Create: `contracts/go/go.mod` (+ `go.sum` via `go mod tidy`)
- Create (generated): `contracts/go/streaming/platform/v1/probe.pb.go`
- Test: `contracts/go/streaming/platform/v1/probe_test.go`

**Interfaces:**
- Produces: proto message `streaming.platform.v1.Probe { string probe_id = 1; string note = 2; }`; Go package `platformv1` at import path `github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/platform/v1`, with type `Probe` (`GetProbeId()`, `GetNote()`); `contracts/check.sh`, which runs lint, breaking, generate and a stale-code check.

- [ ] **Step 1: Write the Go module and a failing round-trip test**

`contracts/go/go.mod`:

```
module github.com/bograh/event-driven-video-streaming-microservices/contracts/go

go 1.26

require google.golang.org/protobuf v1.36.12
```

`contracts/go/streaming/platform/v1/probe_test.go`:

```go
package platformv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	platformv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/platform/v1"
)

func TestProbeRoundTrip(t *testing.T) {
	in := &platformv1.Probe{ProbeId: "p-1", Note: "hello"}

	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out := &platformv1.Probe{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `cd contracts/go && go mod tidy && go test ./...`
Expected: FAIL. The package `.../streaming/platform/v1` has no non-test Go files, or `undefined: platformv1.Probe`.

- [ ] **Step 3: Write the buf config and the proto**

`contracts/proto/buf.yaml`:

```yaml
version: v2
lint:
  use:
    - STANDARD
breaking:
  use:
    - FILE
```

`contracts/proto/buf.gen.yaml`:

```yaml
version: v2
plugins:
  - local: protoc-gen-go
    out: ../go
    opt:
      - module=github.com/bograh/event-driven-video-streaming-microservices/contracts/go
```

`contracts/proto/streaming/platform/v1/probe.proto`:

```proto
syntax = "proto3";

package streaming.platform.v1;

option go_package = "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/platform/v1;platformv1";
option java_multiple_files = true;
option java_package = "com.bograh.streaming.contracts.platform.v1";

// Probe is a smoke-test message used to verify Kafka, the contract builds and
// tooling (Kafbat UI decoding) end to end. It carries no business meaning.
message Probe {
  string probe_id = 1;
  string note = 2;
}
```

- [ ] **Step 4: Write `contracts/check.sh`**

```bash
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
```

Run: `chmod +x contracts/check.sh`

- [ ] **Step 5: Generate, then run the Go test**

Run: `cd contracts/proto && buf lint && buf generate && cd ../go && go mod tidy && go test ./...`
Expected: `buf lint` prints nothing; the file `contracts/go/streaming/platform/v1/probe.pb.go` exists; `ok  github.com/.../contracts/go/streaming/platform/v1`.

- [ ] **Step 6: Commit, then confirm `check.sh` passes on a clean tree**

```bash
git add contracts
git commit -m "feat(contracts): buf setup, Probe smoke message and generated Go module"
contracts/check.sh
```

Expected: `buf breaking: no contracts on origin/main yet, skipping` (before the first push), then `contracts OK`.

---

### Task 7: Java contracts jar

**Files:**
- Create: `contracts/java/pom.xml`
- Create: `contracts/java/mvnw`, `contracts/java/mvnw.cmd`, `contracts/java/.mvn/wrapper/maven-wrapper.properties` (via the wrapper plugin)
- Test: `contracts/java/src/test/java/com/bograh/streaming/contracts/platform/v1/ProbeTest.java`

**Interfaces:**
- Consumes: `contracts/proto/**` (Task 6).
- Produces: `com.bograh.streaming:contracts:0.1.0-SNAPSHOT`, installed with `./mvnw install`; class `com.bograh.streaming.contracts.platform.v1.Probe`.

- [ ] **Step 1: Write `pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>com.bograh.streaming</groupId>
  <artifactId>contracts</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <name>contracts</name>
  <description>Java classes generated from contracts/proto (ADR-0041, ADR-0079)</description>

  <properties>
    <maven.compiler.release>25</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <protobuf.version>4.36.2</protobuf.version>
    <junit.version>6.1.3</junit.version>
    <assertj.version>3.27.7</assertj.version>
  </properties>

  <dependencies>
    <dependency>
      <groupId>com.google.protobuf</groupId>
      <artifactId>protobuf-java</artifactId>
      <version>${protobuf.version}</version>
    </dependency>
    <dependency>
      <groupId>com.google.protobuf</groupId>
      <artifactId>protobuf-java-util</artifactId>
      <version>${protobuf.version}</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <version>${junit.version}</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <version>${assertj.version}</version>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.16.0</version>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>3.6.0</version>
      </plugin>
      <plugin>
        <groupId>io.github.ascopes</groupId>
        <artifactId>protobuf-maven-plugin</artifactId>
        <version>5.1.11</version>
        <configuration>
          <protoc>${protobuf.version}</protoc>
          <sourceDirectories>
            <sourceDirectory>${project.basedir}/../proto</sourceDirectory>
          </sourceDirectories>
        </configuration>
        <executions>
          <execution>
            <goals>
              <goal>generate</goal>
            </goals>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
```

- [ ] **Step 2: Add the Maven Wrapper**

Run: `cd contracts/java && mvn -N org.apache.maven.plugins:maven-wrapper-plugin:3.3.4:wrapper -Dmaven=3.10.0`
Expected: `mvnw`, `mvnw.cmd` and `.mvn/wrapper/maven-wrapper.properties` are created, with `distributionUrl` pointing at `apache-maven/3.10.0`.

- [ ] **Step 3: Write the failing test**

`contracts/java/src/test/java/com/bograh/streaming/contracts/platform/v1/ProbeTest.java`:

```java
package com.bograh.streaming.contracts.platform.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.util.JsonFormat;
import org.junit.jupiter.api.Test;

class ProbeTest {

  @Test
  void roundTripsThroughBinary() throws Exception {
    Probe in = Probe.newBuilder().setProbeId("p-1").setNote("hello").build();

    Probe out = Probe.parseFrom(in.toByteArray());

    assertThat(out).isEqualTo(in);
  }

  @Test
  void printsCamelCaseJsonLikeTheGoSide() throws Exception {
    Probe probe = Probe.newBuilder().setProbeId("p-1").build();

    String json = JsonFormat.printer().omittingInsignificantWhitespace().print(probe);

    assertThat(json).isEqualTo("{\"probeId\":\"p-1\"}");
  }
}
```

- [ ] **Step 4: Run it**

Run: `cd contracts/java && ./mvnw -B -q verify`
Expected: `BUILD SUCCESS` with 2 tests passing; `target/generated-sources/protobuf/.../Probe.java` exists. If the build fails with `Probe cannot be resolved`, the plugin didn't run: check that `<sourceDirectory>` resolves to `contracts/proto`.

- [ ] **Step 5: Install it to the local repository and commit**

```bash
cd contracts/java && ./mvnw -B -q install && cd ../..
git add contracts/java
git commit -m "feat(contracts): java contracts jar generated from proto"
```

---

### Task 8: Kafbat UI with Protobuf decoding

**Files:**
- Create: `deploy/compose/kafbat/config.yml`
- Modify: `deploy/compose/compose.yaml`, `deploy/compose/up.sh`, `deploy/compose/smoke-test.sh`

**Interfaces:**
- Consumes: `contracts/proto/**` (Task 6), topic `smoke.probe.v1` (Task 3).
- Produces: Kafbat UI at `http://127.0.0.1:8080`, cluster `local`. Later phases add `protobufMessageNameByTopic` entries for their topics.

- [ ] **Step 1: Add the failing check**

This check produces a Probe through Kafbat's Protobuf serde (JSON → binary) and reads it back decoded. Field names only appear in decoded output, so finding `probeId` proves decoding works.

```bash
check_kafbat() {
  retry 60 2 sh -c "curl -sf http://127.0.0.1:8080/api/clusters | grep -q '\"status\":\"ONLINE\"'" \
    || fail "kafbat: cluster 'local' not online"
  local id="probe-$(date +%s%N)"
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST \
    "http://127.0.0.1:8080/api/clusters/local/topics/smoke.probe.v1/messages" \
    -H 'Content-Type: application/json' \
    -d "{\"partition\":0,\"key\":\"$id\",\"value\":\"{\\\"probeId\\\":\\\"$id\\\",\\\"note\\\":\\\"smoke\\\"}\",\"keySerde\":\"String\",\"valueSerde\":\"ProtobufFile\"}")
  [[ "$code" == "200" ]] || fail "kafbat: producing a Probe via ProtobufFile serde returned $code"
  curl -s -N --max-time 20 \
    "http://127.0.0.1:8080/api/clusters/local/topics/smoke.probe.v1/messages/v2?mode=LATEST&limit=20&keySerde=String&valueSerde=ProtobufFile" \
    | grep "$id" | grep -q 'probeId' || fail "kafbat: Probe not decoded from protobuf"
  pass kafbat
}
```

Set the default list to `postgres kafka seaweedfs redis mailpit lgtm kafbat`.
Run: `deploy/compose/smoke-test.sh kafbat`
Expected: FAIL (`kafbat: cluster 'local' not online`).

- [ ] **Step 2: Write the Kafbat config**

`deploy/compose/kafbat/config.yml`:

```yaml
kafka:
  clusters:
    - name: local
      bootstrapServers: kafka:9092
      serde:
        - name: ProtobufFile
          properties:
            protobufFilesDir: /protos
            protobufMessageNameByTopic:
              "smoke.probe.v1": streaming.platform.v1.Probe
```

- [ ] **Step 3: Add the service**

```yaml
  kafbat-ui:
    image: kafbat/kafka-ui:v1.5.0
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "127.0.0.1:8080:8080"
    environment:
      SPRING_CONFIG_ADDITIONAL-LOCATION: /etc/kafkaui/config.yml
    volumes:
      - ./kafbat/config.yml:/etc/kafkaui/config.yml:ro
      - ../../contracts/proto:/protos:ro
```

- [ ] **Step 4: Start it from `up.sh`**

Append to `up.sh`, after the init runs:

```bash
"${DC[@]}" up -d kafbat-ui
```

- [ ] **Step 5: Run and verify**

Run: `deploy/compose/up.sh && deploy/compose/smoke-test.sh`
Expected: seven `PASS` lines. If `kafbat` fails on the produce step with a 4xx, open `http://127.0.0.1:8080`, select topic `smoke.probe.v1` → Produce Message, choose value serde `ProtobufFile`, and read the container logs (`docker compose -f deploy/compose/compose.yaml logs kafbat-ui`) for the serde error.

- [ ] **Step 6: Commit**

```bash
git add deploy/compose
git commit -m "feat(compose): kafbat ui decoding protobuf from contracts"
```

---

### Task 9: Cross-language partitioning test (murmur2)

**Files:**
- Create: `tests/partitioning/golden.tsv`
- Create: `tests/partitioning/java/pom.xml` (+ Maven Wrapper)
- Test: `tests/partitioning/java/src/test/java/com/bograh/streaming/partitioning/PartitionGoldenTest.java`
- Create: `tests/partitioning/go/go.mod` (+ `go.sum`)
- Test: `tests/partitioning/go/partition_test.go`

**Interfaces:**
- Produces: `golden.tsv` (`key<TAB>partitions<TAB>expectedPartition`). It's the reference that the Go plumbing library (plan 0c) must also satisfy, using the producer partitioner `kgo.StickyKeyPartitioner(nil)`.

This data was generated with franz-go v1.22.2 `StickyKeyPartitioner(nil)` and cross-checked against a port of Kafka's Java `Utils.murmur2`. Both Java and Go tests must reproduce it (ADR-0033, ADR-0037).

- [ ] **Step 1: Write the golden file**

`tests/partitioning/golden.tsv` (tab-separated; the `#` line is skipped):

```
# key	partitions	expected
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11	1	0
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11	3	2
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11	6	5
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11	12	11
5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	1	0
5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	3	0
5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	6	0
5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	12	6
9e8d7c6b-5a49-4382-b1a0-f9e8d7c6b5a4	1	0
9e8d7c6b-5a49-4382-b1a0-f9e8d7c6b5a4	3	2
9e8d7c6b-5a49-4382-b1a0-f9e8d7c6b5a4	6	2
9e8d7c6b-5a49-4382-b1a0-f9e8d7c6b5a4	12	8
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11:5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	1	0
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11:5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	3	0
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11:5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	6	0
0b6f3b7e-4a51-4c1e-9d38-2f1f6f3a9c11:5f2c1d9a-8e7b-4b6a-a0c3-1d2e3f4a5b6c	12	0
a	1	0
a	3	1
a	6	4
a	12	4
vidéo-ñ-日本	1	0
vidéo-ñ-日本	3	1
vidéo-ñ-日本	6	1
vidéo-ñ-日本	12	7
```

Make sure the separators are real tab characters. Check with `grep -c $'\t' tests/partitioning/golden.tsv`, which should print `25`.

- [ ] **Step 2: Write the Go test**

`tests/partitioning/go/go.mod`:

```
module github.com/bograh/event-driven-video-streaming-microservices/tests/partitioning/go

go 1.26

require github.com/twmb/franz-go v1.22.2
```

`tests/partitioning/go/partition_test.go`:

```go
package partitioning

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The Go plumbing library must configure producers with this partitioner so that
// keyed records land on the same partition as Java producers (ADR-0033, ADR-0037).
func TestStickyKeyPartitionerMatchesGolden(t *testing.T) {
	f, err := os.Open("../golden.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	p := kgo.StickyKeyPartitioner(nil).ForTopic("any")
	rows := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "\t")
		n, _ := strconv.Atoi(parts[1])
		want, _ := strconv.Atoi(parts[2])
		got := p.Partition(&kgo.Record{Key: []byte(parts[0])}, n)
		if got != want {
			t.Errorf("key %q partitions %d: got %d want %d", parts[0], n, got, want)
		}
		rows++
	}
	if rows != 24 {
		t.Fatalf("expected 24 golden rows, read %d", rows)
	}
}
```

- [ ] **Step 3: Run the Go test**

Run: `cd tests/partitioning/go && go mod tidy && go test ./...`
Expected: `ok`. To confirm the test can fail, temporarily change one expected value in `golden.tsv`, check the test reports a mismatch, then revert the change.

- [ ] **Step 4: Write the Java project and test**

`tests/partitioning/java/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.bograh.streaming</groupId>
  <artifactId>partitioning-test</artifactId>
  <version>0.1.0-SNAPSHOT</version>

  <properties>
    <maven.compiler.release>25</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
  </properties>

  <dependencies>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>4.4.0</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <version>6.1.3</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <version>3.27.7</version>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.16.0</version>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>3.6.0</version>
      </plugin>
    </plugins>
  </build>
</project>
```

Run: `cd tests/partitioning/java && mvn -N org.apache.maven.plugins:maven-wrapper-plugin:3.3.4:wrapper -Dmaven=3.10.0`

`tests/partitioning/java/src/test/java/com/bograh/streaming/partitioning/PartitionGoldenTest.java`:

```java
package com.bograh.streaming.partitioning;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** The Java producer's keyed-record partitioning must match the shared golden file (ADR-0033). */
class PartitionGoldenTest {

  private static final Path GOLDEN = Path.of("../golden.tsv");

  static List<String[]> rows() throws IOException {
    return Files.readAllLines(GOLDEN, UTF_8).stream()
        .filter(l -> !l.isBlank() && !l.startsWith("#"))
        .map(l -> l.split("\t"))
        .toList();
  }

  static Stream<Arguments> goldenRows() throws IOException {
    return rows().stream()
        .map(p -> Arguments.of(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2])));
  }

  @Test
  void goldenFileHasAllRows() throws IOException {
    assertThat(rows()).hasSize(24);
  }

  @ParameterizedTest(name = "{0} over {1} partitions -> {2}")
  @MethodSource("goldenRows")
  void defaultProducerPartitionMatchesGolden(String key, int partitions, int expected) {
    assertThat(BuiltInPartitioner.partitionForKey(key.getBytes(UTF_8), partitions)).isEqualTo(expected);
  }
}
```

- [ ] **Step 5: Run the Java test**

Run: `cd tests/partitioning/java && ./mvnw -B -q verify`
Expected: `BUILD SUCCESS`, 25 tests (24 parameterised plus 1).

- [ ] **Step 6: Commit**

```bash
git add tests/partitioning
git commit -m "test: java and go producers agree on murmur2 partitioning"
```

---

### Task 10: SeaweedFS compatibility spike — Java SDK

**Files:**
- Create: `spikes/seaweedfs/java/pom.xml` (+ Maven Wrapper)
- Test: `spikes/seaweedfs/java/src/test/java/com/bograh/streaming/spikes/seaweedfs/SeaweedFsS3CompatibilityTest.java`

**Interfaces:**
- Consumes: `deploy/compose/seaweedfs/s3.json` (Task 4).
- Produces: evidence (passing tests) that the flows Video and the gateway rely on work against SeaweedFS 4.48 with AWS SDK for Java 2.57.2 (ADR-0008). Findings are recorded in Task 13.

- [ ] **Step 1: Write `pom.xml` and the wrapper**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.bograh.streaming</groupId>
  <artifactId>seaweedfs-spike</artifactId>
  <version>0.1.0-SNAPSHOT</version>

  <properties>
    <maven.compiler.release>25</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>software.amazon.awssdk</groupId>
        <artifactId>bom</artifactId>
        <version>2.57.2</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
    </dependencies>
  </dependencyManagement>

  <dependencies>
    <dependency>
      <groupId>software.amazon.awssdk</groupId>
      <artifactId>s3</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers</artifactId>
      <version>2.0.5</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.testcontainers</groupId>
      <artifactId>testcontainers-junit-jupiter</artifactId>
      <version>2.0.5</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <version>6.1.3</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <version>3.27.7</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-simple</artifactId>
      <version>2.0.20</version>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.16.0</version>
      </plugin>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-surefire-plugin</artifactId>
        <version>3.6.0</version>
      </plugin>
    </plugins>
  </build>
</project>
```

Run: `cd spikes/seaweedfs/java && mvn -N org.apache.maven.plugins:maven-wrapper-plugin:3.3.4:wrapper -Dmaven=3.10.0`

- [ ] **Step 2: Write the compatibility tests**

`spikes/seaweedfs/java/src/test/java/com/bograh/streaming/spikes/seaweedfs/SeaweedFsS3CompatibilityTest.java`:

```java
package com.bograh.streaming.spikes.seaweedfs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;

/**
 * Spike for ADR-0008: the S3 flows the platform depends on must work against SeaweedFS.
 * Pre-signed PUT (browser upload), multipart with pre-signed parts, abort (orphan sweeper,
 * ADR-0007), HEAD (complete-upload check), pre-signed GET, and auth enforcement.
 */
@Testcontainers
class SeaweedFsS3CompatibilityTest {

  private static final String ACCESS_KEY = "devaccesskey";
  private static final String SECRET_KEY = "devsecretkey";
  private static final String BUCKET = "uploads";
  private static final int MIB = 1024 * 1024;

  @Container
  static final GenericContainer<?> SEAWEED =
      new GenericContainer<>(DockerImageName.parse("chrislusf/seaweedfs:4.48"))
          .withCopyFileToContainer(
              MountableFile.forHostPath(Path.of("../../../deploy/compose/seaweedfs/s3.json")),
              "/etc/seaweedfs/s3.json")
          .withCommand("server", "-dir=/data", "-s3", "-s3.port=8333",
              "-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=1024")
          .withExposedPorts(8333)
          .waitingFor(Wait.forHttp("/").forPort(8333)
              .forStatusCodeMatching(code -> code == 200 || code == 403)
              .withStartupTimeout(Duration.ofMinutes(2)));

  private static S3Client s3;
  private static S3Presigner presigner;
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  @BeforeAll
  static void setUp() throws Exception {
    URI endpoint = URI.create("http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333));
    var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create(ACCESS_KEY, SECRET_KEY));
    var pathStyle = S3Configuration.builder().pathStyleAccessEnabled(true).build();

    s3 = S3Client.builder()
        .endpointOverride(endpoint)
        .region(Region.US_EAST_1)
        .credentialsProvider(credentials)
        .serviceConfiguration(pathStyle)
        .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
        .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
        .build();
    presigner = S3Presigner.builder()
        .endpointOverride(endpoint)
        .region(Region.US_EAST_1)
        .credentialsProvider(credentials)
        .serviceConfiguration(pathStyle)
        .build();

    // The S3 gateway answers before the filer/volume are ready for writes; retry bucket creation.
    Exception last = null;
    for (int i = 0; i < 30; i++) {
      try {
        s3.createBucket(b -> b.bucket(BUCKET));
        return;
      } catch (S3Exception e) {
        if ("BucketAlreadyOwnedByYou".equals(e.awsErrorDetails().errorCode())) return;
        last = e;
      } catch (Exception e) {
        last = e;
      }
      Thread.sleep(1000);
    }
    throw last;
  }

  private static String newKey() {
    return UUID.randomUUID() + "/source";
  }

  private static HttpRequest.Builder withSignedHeaders(HttpRequest.Builder builder, Map<String, List<String>> headers) {
    headers.forEach((name, values) -> {
      if (!name.equalsIgnoreCase("host")) values.forEach(v -> builder.header(name, v));
    });
    return builder;
  }

  @Test
  void presignedPutThenPresignedGetRoundTrips() throws Exception {
    String key = newKey();
    byte[] body = "fake video bytes".getBytes();

    var put = presigner.presignPutObject(p -> p.signatureDuration(Duration.ofMinutes(10))
        .putObjectRequest(r -> r.bucket(BUCKET).key(key).contentType("video/mp4")));
    var putResponse = HTTP.send(
        withSignedHeaders(HttpRequest.newBuilder(put.url().toURI()), put.signedHeaders())
            .PUT(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
        HttpResponse.BodyHandlers.ofString());
    assertThat(putResponse.statusCode()).as(putResponse.body()).isEqualTo(200);

    var get = presigner.presignGetObject(p -> p.signatureDuration(Duration.ofMinutes(10))
        .getObjectRequest(r -> r.bucket(BUCKET).key(key)));
    var getResponse = HTTP.send(HttpRequest.newBuilder(get.url().toURI()).GET().build(),
        HttpResponse.BodyHandlers.ofByteArray());
    assertThat(getResponse.statusCode()).isEqualTo(200);
    assertThat(getResponse.body()).isEqualTo(body);
  }

  @Test
  void multipartUploadWithPresignedPartsCompletes() throws Exception {
    String key = newKey();
    String uploadId = s3.createMultipartUpload(r -> r.bucket(BUCKET).key(key).contentType("video/mp4")).uploadId();

    byte[] part1 = new byte[5 * MIB];
    Arrays.fill(part1, (byte) 'a');
    byte[] part2 = new byte[1024];
    Arrays.fill(part2, (byte) 'b');
    List<CompletedPart> completed = new ArrayList<>();
    byte[][] parts = {part1, part2};
    for (int i = 0; i < parts.length; i++) {
      int partNumber = i + 1;
      var presigned = presigner.presignUploadPart(p -> p.signatureDuration(Duration.ofMinutes(10))
          .uploadPartRequest(r -> r.bucket(BUCKET).key(key).uploadId(uploadId).partNumber(partNumber)));
      var response = HTTP.send(
          withSignedHeaders(HttpRequest.newBuilder(presigned.url().toURI()), presigned.signedHeaders())
              .PUT(HttpRequest.BodyPublishers.ofByteArray(parts[i])).build(),
          HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
      String etag = response.headers().firstValue("ETag").orElseThrow();
      completed.add(CompletedPart.builder().partNumber(partNumber).eTag(etag).build());
    }

    s3.completeMultipartUpload(r -> r.bucket(BUCKET).key(key).uploadId(uploadId)
        .multipartUpload(CompletedMultipartUpload.builder().parts(completed).build()));

    var head = s3.headObject(r -> r.bucket(BUCKET).key(key));
    assertThat(head.contentLength()).isEqualTo((long) part1.length + part2.length);
  }

  @Test
  void abortedMultipartUploadIsNoLongerListed() {
    String key = newKey();
    String uploadId = s3.createMultipartUpload(r -> r.bucket(BUCKET).key(key)).uploadId();

    s3.abortMultipartUpload(r -> r.bucket(BUCKET).key(key).uploadId(uploadId));

    var uploads = s3.listMultipartUploads(r -> r.bucket(BUCKET)).uploads();
    assertThat(uploads).noneMatch(u -> u.uploadId().equals(uploadId));
  }

  @Test
  void headOnMissingObjectReturns404() {
    assertThatThrownBy(() -> s3.headObject(r -> r.bucket(BUCKET).key(newKey())))
        .isInstanceOfSatisfying(S3Exception.class, e -> assertThat(e.statusCode()).isEqualTo(404));
  }

  @Test
  void unsignedRequestIsRejected() throws Exception {
    String key = newKey();
    s3.putObject(r -> r.bucket(BUCKET).key(key), software.amazon.awssdk.core.sync.RequestBody.fromString("x"));
    URI endpoint = URI.create("http://" + SEAWEED.getHost() + ":" + SEAWEED.getMappedPort(8333));

    var response = HTTP.send(HttpRequest.newBuilder(endpoint.resolve("/" + BUCKET + "/" + key)).GET().build(),
        HttpResponse.BodyHandlers.discarding());

    assertThat(response.statusCode()).isEqualTo(403);
  }
}
```

- [ ] **Step 3: Run the spike**

Run: `cd spikes/seaweedfs/java && ./mvnw -B verify`
Expected: `Tests run: 5, Failures: 0, Errors: 0`. **A failure here is a finding, not something to work around silently.** Record which flow failed and the error in Task 13's `FINDINGS.md`, and tell the decision-maker before phase 1. For example, a 403 on a pre-signed PUT with `video/mp4` points to a signed-header mismatch, and a missing ETag means multipart can't complete.

- [ ] **Step 4: Commit**

```bash
git add spikes/seaweedfs/java
git commit -m "test(spike): seaweedfs s3 compatibility with the java sdk"
```

---

### Task 11: SeaweedFS compatibility spike — Go SDK

**Files:**
- Create: `spikes/seaweedfs/go/go.mod` (+ `go.sum`)
- Test: `spikes/seaweedfs/go/s3_compat_test.go`

**Interfaces:**
- Consumes: `deploy/compose/seaweedfs/s3.json`.
- Produces: the same evidence as Task 10, for AWS SDK for Go v2 (used by the transcoder and thumbnailer).

- [ ] **Step 1: Write `go.mod`**

```
module github.com/bograh/event-driven-video-streaming-microservices/spikes/seaweedfs/go

go 1.26

require (
	github.com/aws/aws-sdk-go-v2 v1.47.3
	github.com/aws/aws-sdk-go-v2/credentials v1.20.9
	github.com/aws/aws-sdk-go-v2/service/s3 v1.114.4
	github.com/testcontainers/testcontainers-go v0.44.0
)
```

- [ ] **Step 2: Write the tests**

`spikes/seaweedfs/go/s3_compat_test.go`:

```go
package seaweedfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Spike for ADR-0008 (Go side). Mirrors the Java spike.

const bucket = "uploads"

var (
	endpoint  string
	client    *s3.Client
	presigner *s3.PresignClient
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	cfgPath, err := filepath.Abs("../../../deploy/compose/seaweedfs/s3.json")
	if err != nil {
		panic(err)
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "chrislusf/seaweedfs:4.48",
			Cmd: []string{"server", "-dir=/data", "-s3", "-s3.port=8333",
				"-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=1024"},
			ExposedPorts: []string{"8333/tcp"},
			Files: []testcontainers.ContainerFile{{
				HostFilePath: cfgPath, ContainerFilePath: "/etc/seaweedfs/s3.json", FileMode: 0o644,
			}},
			WaitingFor: wait.ForHTTP("/").WithPort("8333/tcp").
				WithStatusCodeMatcher(func(s int) bool { return s == 200 || s == 403 }).
				WithStartupTimeout(2 * time.Minute),
		},
		Started: true,
	})
	if err != nil {
		panic(err)
	}
	host, _ := c.Host(ctx)
	port, _ := c.MappedPort(ctx, "8333/tcp")
	endpoint = fmt.Sprintf("http://%s:%s", host, port.Port())

	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("devaccesskey", "devsecretkey", ""),
	}
	client = s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	presigner = s3.NewPresignClient(client)

	if err := createBucketWithRetry(ctx); err != nil {
		panic(err)
	}
	code := m.Run()
	_ = c.Terminate(ctx)
	os.Exit(code)
}

// The S3 gateway answers before the filer/volume are ready for writes; retry.
func createBucketWithRetry(ctx context.Context) error {
	var last error
	for i := 0; i < 30; i++ {
		_, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		var owned *types.BucketAlreadyOwnedByYou
		if err == nil || errors.As(err, &owned) {
			return nil
		}
		last = err
		time.Sleep(time.Second)
	}
	return last
}

func newKey() string { return fmt.Sprintf("%d/source", time.Now().UnixNano()) }

func doPresigned(t *testing.T, req *v4.PresignedHTTPRequest, body []byte) *http.Response {
	t.Helper()
	httpReq, err := http.NewRequest(req.Method, req.URL, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, values := range req.SignedHeader {
		if http.CanonicalHeaderKey(name) == "Host" {
			continue
		}
		for _, v := range values {
			httpReq.Header.Add(name, v)
		}
	}
	httpReq.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestPresignedPutThenPresignedGetRoundTrips(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	body := []byte("fake video bytes")

	put, err := presigner.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), ContentType: aws.String("video/mp4"),
	}, s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	resp := doPresigned(t, put, body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("presigned PUT: status %d", resp.StatusCode)
	}

	get, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)},
		s3.WithPresignExpires(10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	getResp := doPresigned(t, get, nil)
	defer getResp.Body.Close()
	got, _ := io.ReadAll(getResp.Body)
	if getResp.StatusCode != 200 || !bytes.Equal(got, body) {
		t.Fatalf("presigned GET: status %d body %q", getResp.StatusCode, got)
	}
}

func TestMultipartUploadWithPresignedPartsCompletes(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), ContentType: aws.String("video/mp4"),
	})
	if err != nil {
		t.Fatal(err)
	}
	parts := [][]byte{bytes.Repeat([]byte("a"), 5*1024*1024), bytes.Repeat([]byte("b"), 1024)}
	var completed []types.CompletedPart
	for i, data := range parts {
		n := int32(i + 1)
		req, err := presigner.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId, PartNumber: aws.Int32(n),
		}, s3.WithPresignExpires(10*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		resp := doPresigned(t, req, data)
		resp.Body.Close()
		etag := resp.Header.Get("ETag")
		if resp.StatusCode != 200 || etag == "" {
			t.Fatalf("part %d: status %d etag %q", n, resp.StatusCode, etag)
		}
		completed = append(completed, types.CompletedPart{PartNumber: aws.Int32(n), ETag: aws.String(etag)})
	}

	_, err = client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	})
	if err != nil {
		t.Fatal(err)
	}
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(parts[0]) + len(parts[1])); aws.ToInt64(head.ContentLength) != want {
		t.Fatalf("content length %d want %d", aws.ToInt64(head.ContentLength), want)
	}
}

func TestAbortedMultipartUploadIsNoLongerListed(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	created, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String(bucket), Key: aws.String(key), UploadId: created.UploadId,
	}); err != nil {
		t.Fatal(err)
	}
	list, err := client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range list.Uploads {
		if aws.ToString(u.UploadId) == aws.ToString(created.UploadId) {
			t.Fatalf("aborted upload %s still listed", aws.ToString(created.UploadId))
		}
	}
}

func TestHeadOnMissingObjectReturns404(t *testing.T) {
	_, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(newKey())})
	var respErr *smithyhttp.ResponseError
	if !errors.As(err, &respErr) || respErr.HTTPStatusCode() != 404 {
		t.Fatalf("expected 404, got %v", err)
	}
}

func TestUnsignedRequestIsRejected(t *testing.T) {
	ctx := context.Background()
	key := newKey()
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("x")),
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, err := http.Get(endpoint + "/" + bucket + "/" + key)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("unsigned GET: status %d, want 403", resp.StatusCode)
	}
}
```

- [ ] **Step 3: Resolve dependencies and run**

Run: `cd spikes/seaweedfs/go && go mod tidy && go test -v ./...`
Expected: five `--- PASS` lines and `ok`. As in Task 10, any failure is a finding to record and report.

- [ ] **Step 4: Commit**

```bash
git add spikes/seaweedfs/go
git commit -m "test(spike): seaweedfs s3 compatibility with the go sdk"
```

---

### Task 12: CI workflows (GitHub Actions, path-filtered)

**Files:**
- Create: `.github/actions/setup-java25/action.yml`
- Create: `.github/actions/setup-go126/action.yml`
- Create: `.github/workflows/contracts.yml`
- Create: `.github/workflows/compose.yml`
- Create: `.github/workflows/partitioning.yml`
- Create: `.github/workflows/seaweedfs-spike.yml`

**Interfaces:**
- Produces: the composite actions `./.github/actions/setup-java25` and `./.github/actions/setup-go126`, which later service workflows reuse (ADR-0071).

- [ ] **Step 1: Composite actions**

`.github/actions/setup-java25/action.yml`:

```yaml
name: Set up Java 25
description: Temurin 25 with Maven cache
runs:
  using: composite
  steps:
    - uses: actions/setup-java@v5
      with:
        distribution: temurin
        java-version: "25"
        cache: maven
```

`.github/actions/setup-go126/action.yml`:

```yaml
name: Set up Go 1.26
description: Go 1.26 with module cache
inputs:
  cache-dependency-path:
    description: go.sum path(s) for the cache key
    required: false
    default: "**/go.sum"
runs:
  using: composite
  steps:
    - uses: actions/setup-go@v6
      with:
        go-version: "1.26"
        cache-dependency-path: ${{ inputs.cache-dependency-path }}
```

- [ ] **Step 2: Contracts workflow**

`.github/workflows/contracts.yml`:

```yaml
name: contracts
on:
  push:
    branches: [main]
    paths: ["contracts/**", ".github/workflows/contracts.yml", ".github/actions/**"]
  pull_request:
    paths: ["contracts/**", ".github/workflows/contracts.yml", ".github/actions/**"]

jobs:
  proto:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
        with:
          fetch-depth: 0
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: contracts/go/go.sum
      - name: Install buf and protoc-gen-go
        run: |
          go install github.com/bufbuild/buf/cmd/buf@v1.75.0
          go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
      - name: Lint, breaking, generate, stale check
        run: contracts/check.sh

  go:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: contracts/go/go.sum
      - run: go vet ./... && go test ./...
        working-directory: contracts/go

  java:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-java25
      - run: ./mvnw -B verify
        working-directory: contracts/java
```

On `push` to main, `origin/main` is the commit being built, so `buf breaking` compares the contracts with themselves. That's harmless; the real check runs on pull requests.

- [ ] **Step 3: Compose smoke workflow**

`.github/workflows/compose.yml`:

```yaml
name: compose
on:
  push:
    branches: [main]
    paths: ["deploy/compose/**", "contracts/proto/**", ".github/workflows/compose.yml"]
  pull_request:
    paths: ["deploy/compose/**", "contracts/proto/**", ".github/workflows/compose.yml"]

jobs:
  smoke:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - name: Start stack
        run: deploy/compose/up.sh
      - name: Smoke test
        run: deploy/compose/smoke-test.sh
      - name: Logs on failure
        if: failure()
        run: docker compose -f deploy/compose/compose.yaml logs --no-color
      - name: Tear down
        if: always()
        run: docker compose -f deploy/compose/compose.yaml down -v
```

- [ ] **Step 4: Partitioning and spike workflows**

`.github/workflows/partitioning.yml`:

```yaml
name: partitioning
on:
  push:
    branches: [main]
    paths: ["tests/partitioning/**", ".github/workflows/partitioning.yml"]
  pull_request:
    paths: ["tests/partitioning/**", ".github/workflows/partitioning.yml"]

jobs:
  go:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: tests/partitioning/go/go.sum
      - run: go test ./...
        working-directory: tests/partitioning/go
  java:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-java25
      - run: ./mvnw -B verify
        working-directory: tests/partitioning/java
```

`.github/workflows/seaweedfs-spike.yml`:

```yaml
name: seaweedfs-spike
on:
  push:
    branches: [main]
    paths: ["spikes/seaweedfs/**", "deploy/compose/seaweedfs/**", ".github/workflows/seaweedfs-spike.yml"]
  pull_request:
    paths: ["spikes/seaweedfs/**", "deploy/compose/seaweedfs/**", ".github/workflows/seaweedfs-spike.yml"]

jobs:
  java:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-java25
      - run: ./mvnw -B verify
        working-directory: spikes/seaweedfs/java
  go:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: spikes/seaweedfs/go/go.sum
      - run: go test -v ./...
        working-directory: spikes/seaweedfs/go
```

- [ ] **Step 5: Validate the workflow syntax locally**

Run: `docker run --rm -v "$PWD:/repo" -w /repo rhysd/actionlint:latest -color`
Expected: no output (exit 0).

- [ ] **Step 6: Commit, push and watch the runs**

```bash
git add .github
git commit -m "ci: path-filtered workflows for contracts, compose, partitioning and spike"
git push
gh run list --limit 6
```

Expected: the `contracts`, `compose`, `partitioning` and `seaweedfs-spike` runs all complete with `success`. Inspect a failure with `gh run view <id> --log-failed`.

---

### Task 13: Developer docs and spike findings

**Files:**
- Create: `README.md`
- Create: `deploy/compose/README.md`
- Create: `spikes/seaweedfs/FINDINGS.md`

- [ ] **Step 1: Root README**

`README.md`:

````markdown
# Event-Driven Video Streaming Microservices

A learning project: a video streaming backend built as event-driven microservices on Apache Kafka.

* Architecture: [`docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md`](docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md)
* Decisions: [`docs/adr/`](docs/adr/README.md)

## Quickstart

```bash
scripts/check-toolchain.sh          # Java 25, Go 1.26+, Docker Compose, buf, protoc-gen-go
deploy/compose/up.sh                # start the local stack
deploy/compose/smoke-test.sh        # verify every component
contracts/check.sh                  # lint/breaking/generate the Protobuf contracts
```

See [`deploy/compose/README.md`](deploy/compose/README.md) for ports and credentials.
````

- [ ] **Step 2: Compose README**

`deploy/compose/README.md`:

````markdown
# Local stack

All ports are bound to `127.0.0.1`. Credentials are for local development only.

| Component | Address | Credentials / notes |
|---|---|---|
| PostgreSQL 18 | `localhost:5432` | admin `postgres`/`postgres`; per service: user = password = db = `identity`, `video`, `media`, `engagement`, `notification`, `analytics` |
| Kafka 4.4 (KRaft) | `localhost:29092` (host), `kafka:9092` (containers) | topics only from `kafka/topics.conf`; auto-create disabled |
| SeaweedFS S3 | `http://localhost:8333` | `devaccesskey`/`devsecretkey`, region `us-east-1`, path-style; buckets `uploads`, `media` |
| Redis 8 | `localhost:6379` | — |
| Mailpit | SMTP `localhost:1025`, UI `http://localhost:8025` | — |
| Grafana LGTM | UI `http://localhost:3000`, OTLP `localhost:4317` (gRPC) / `4318` (HTTP) | `admin`/`admin` |
| Kafbat UI | `http://localhost:8080` | decodes Protobuf from `contracts/proto` |

## Commands

```bash
./up.sh                                   # start + provision topics and buckets
./smoke-test.sh [component...]            # postgres kafka seaweedfs redis mailpit lgtm kafbat
docker compose -f compose.yaml down -v    # stop and delete data
```

## Adding a topic

Add a line to `kafka/topics.conf` (`<name> <partitions> <configs|->`), then run
`docker compose -f compose.yaml run --rm kafka-init`. If the topic carries Protobuf, also map it in
`kafbat/config.yml` under `protobufMessageNameByTopic`.
````

- [ ] **Step 3: Record the spike findings**

Write `spikes/seaweedfs/FINDINGS.md` from the **actual** results of Tasks 10–11. Use this layout, with one row per flow, marking each ✅ or ❌ from what you observed. For each ❌, give the error and the test output line:

```markdown
# SeaweedFS 4.48 S3 compatibility (ADR-0008 spike)

Run on: <date>, AWS SDK for Java 2.57.2, AWS SDK for Go v2 (service/s3 v1.114.4).

| Flow | Used by | Java | Go |
|---|---|---|---|
| Pre-signed PUT with Content-Type | Client upload (Video) | | |
| Pre-signed GET | Diagnostics / tools | | |
| Multipart with pre-signed parts + complete | Large uploads (Video) | | |
| Abort multipart, not listed afterwards | Orphan sweeper (ADR-0007) | | |
| HEAD missing object → 404 | Complete-upload check (Video) | | |
| Unsigned request → 403 | Auth is enforced | | |

Required client settings: path-style addressing; checksum calculation and validation `WHEN_REQUIRED`.

Conclusion: <SeaweedFS is suitable for phase 1 | the following flows need a decision: …>
```

If any flow failed, stop and report it to the decision-maker before phase 1 starts.

- [ ] **Step 4: Final full verification**

Run:

```bash
scripts/check-toolchain.sh \
 && deploy/compose/up.sh && deploy/compose/smoke-test.sh \
 && contracts/check.sh \
 && (cd contracts/go && go test ./...) && (cd contracts/java && ./mvnw -B -q verify) \
 && (cd tests/partitioning/go && go test ./...) && (cd tests/partitioning/java && ./mvnw -B -q verify) \
 && (cd spikes/seaweedfs/go && go test ./...) && (cd spikes/seaweedfs/java && ./mvnw -B -q verify)
```

Expected: everything passes; seven smoke `PASS` lines; `contracts OK`.

- [ ] **Step 5: Commit and push**

```bash
git add README.md deploy/compose/README.md spikes/seaweedfs/FINDINGS.md
git commit -m "docs: quickstart, local stack reference and seaweedfs spike findings"
git push
```
