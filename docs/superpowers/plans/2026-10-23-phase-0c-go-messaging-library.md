# Phase 0c — Go Messaging Library Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `libs/go/messaging`, the shared Go library that gives every Go service the same messaging guarantees as the Java library (`libs/java/messaging`):
- the transactional outbox (immediate async publish after commit, `SKIP LOCKED` sweeper, purge);
- the inbox;
- record headers with trace context;
- a franz-go group consumer with goroutine-per-partition processing, marked-offset commits, classified retries, per-group DLTs with text metadata headers, and redrive topics;
- pausing while a circuit breaker is open.

The plan also switches the Java library to the shared DLT headers (ADR-0093).

**Architecture:** A plain Go module of small packages with no global state. Services wire it explicitly: they build a franz-go client with `producer.Options`, then call:
- `schema.Migrate` after their own migrations;
- `outbox.New(...).Run(ctx)`;
- `inbox.RunPurger`;
- `consumer.New(...).Run(ctx)`.

The library's tables are identical to the Java library's. They live in each service's database and are migrated by goose with their own history table. Everything is verified against real Postgres 18 and Kafka 4.4 containers via testcontainers-go.

**Tech Stack:** Go 1.26 and the following modules:

| Purpose | Module and version |
|---|---|
| Kafka client and admin | franz-go v1.22.2 (`kgo`), `kadm` v1.19.0 |
| Circuit breaker | failsafe-go v0.9.8 |
| Postgres | pgx v5.11.0 (`pgxpool`, `stdlib`) |
| Migrations | goose v3.29.0 |
| Tracing | OpenTelemetry Go v1.47.0 |
| UUIDs | google/uuid v1.6.0 |
| Protobuf | google.golang.org/protobuf v1.36.12 |
| Tests | testcontainers-go v0.44.0, testify v1.12.1 |

The Java task uses the existing Java 25 and Spring Kafka 4.1.2 stack.

**Spec and decisions:** `docs/superpowers/specs/2026-10-22-event-driven-video-streaming-architecture-design.md` §5 and §11, and these ADRs:
- 0033, 0034, 0035, 0036, 0037, 0038;
- 0055, 0056, 0068, 0073, 0076, 0078;
- 0081–0086, 0088, 0089–0093.

## Global Constraints

- **Toolchain and module** (ADR-0039, ADR-0073):
  - Go 1.26 (`go 1.26.0` in `go.mod`).
  - Module path `github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging`, in `libs/go/messaging`.
  - Technical plumbing only, with no business logic.
- **Kafka client** (ADR-0037, ADR-0033): franz-go only. Producers use `kgo.StickyKeyPartitioner(nil)` (murmur2, matching Java; see `tests/partitioning`).
- **Producer** (ADR-0083): idempotent (franz-go's default; never `DisableIdempotentWrite`), `kgo.RequiredAcks(kgo.AllISRAcks())`, in-flight requests left to franz-go (it rejects `MaxProduceRequestsInflightPerBroker` other than 1 while idempotent, and stays within ADR-0083's 5), zstd compression, delivery timeout 30 s, request timeout 10 s, no transactions.
- **Record headers** (ADR-0076, ADR-0068):
  - `event-id` is a UUID assigned when the outbox row is written.
  - `event-type` is the Protobuf full message name.
  - `occurred-at` is RFC 3339 / ISO-8601 UTC.
  - `producer` is the deployable name.
  - `traceparent` and `tracestate` are only set when non-empty.
  - The value is bare Protobuf bytes. The key is the entity ID string.
- **Tables** (ADR-0091): `outbox_events` and `processed_events`, with exactly the Java library's DDL (`libs/java/messaging/src/main/resources/db/messaging-migration/V1__outbox_and_inbox.sql`).
- **Migrations** (ADR-0092, ADR-0088): goose with embedded SQL and its own history table `goose_db_version_messaging`. The service runs its own migrations first, then `schema.Migrate`.
- **Outbox** (ADR-0034, ADR-0082, ADR-0086, ADR-0088):
  - The state change and the outbox row are written in one transaction.
  - After commit, rows go to a bounded dispatcher (4 workers, queue 1,000). If the queue is full, the rows are left for the sweeper.
  - A publish batch stops at the first failure, and the acknowledged IDs are a prefix of the batch. Acks are awaited for at most 35 s.
- **Sweeper** (ADR-0081, ADR-0086): every 5 s, unsent rows older than 10 s, batch 100, `FOR UPDATE SKIP LOCKED` in one short transaction. Each sweep drains while full batches come back.
- **Purges** (ADR-0084, ADR-0085, ADR-0088):
  - Outbox: hourly, sent rows older than 3 days; unsent rows are never purged.
  - Inbox: daily, rows older than 35 days.
  - Both delete in batches of 1,000 and first run 1 minute after start.
- **Consumer errors** (ADR-0036, ADR-0086, ADR-0055, ADR-0056):
  - Permanent errors (`event.Permanent`, or a Protobuf parse error) go straight to the DLT.
  - Other errors retry with backoff 500 ms ×2, capped at 10 s, with ±20 % jitter (100 ms at the initial interval), for 5 attempts in total, then go to the DLT.
  - `breaker.ErrOpen` never goes to the DLT. It is retried every 1 s, and the attempt count restarts.
  - The DLT is `<original-topic>.<group>.dlt`. A record read from `<topic>.<group>.redrive` goes to `<topic>.<group>.dlt`.
- **Consumer model** (ADR-0089, ADR-0090):
  - One goroutine per assigned partition.
  - `kgo.AutoCommitMarks()` and `kgo.BlockRebalanceOnPoll()`. A record is marked after it succeeds or is dead-lettered.
  - Revocation stops the partition workers, then commits marks synchronously.
  - The consumer also subscribes to each topic's redrive topic.
- **DLT headers** (ADR-0093): the original headers are kept, and these UTF-8 text headers are added, replacing any earlier ones:

  | Header | Value |
  |---|---|
  | `dlt-original-topic` | the topic the record was consumed from |
  | `dlt-original-partition` | decimal partition |
  | `dlt-original-offset` | decimal offset |
  | `dlt-consumer-group` | the consumer group |
  | `dlt-error-class` | Go: `%T` of the error without the permanent marker. Java: the FQCN |
  | `dlt-error-message` | at most 4,000 bytes, valid UTF-8 |
  | `dlt-attempts` | the attempt count |
  | `dlt-failed-at` | ISO-8601 UTC |
- **Circuit breaker** (ADR-0038, ADR-0086): failsafe-go.
  - It opens on 10 failures in the last 20 calls.
  - Calls that succeed but take longer than 5 s count as failures.
  - It stays open for 30 s.
  - In half-open, it closes on 2 successes out of 3.
  - While any bound breaker is open, the consumer pauses fetching from all its topics. It resumes when the open delay elapses or the breaker leaves the open state.
- **Tests** (ADR-0070):
  - Real infrastructure through `internal/testkit`: `postgres:18.6-alpine` and `apache/kafka:4.4.0` in KRaft mode, the same images as `deploy/compose`.
  - Each test gets its own database and its own topics.
  - Topics have 3 partitions and replication factor 1 (ADR-0078).
- **Workflow:** run Go commands from `libs/go/messaging`. Commit after every task using Conventional Commits with the scope `messaging-go`, or `messaging-java` for Task 13. Do not push.

---

## File Structure

```
libs/go/messaging/
  go.mod, go.sum
  README.md                                   # usage (Task 14)
  internal/testkit/testkit.go                 # shared Postgres + Kafka containers (Task 1)
  internal/periodic/periodic.go               # fixed-interval runner (Task 7)
  topics/topics.go                            # DLT / redrive names (Task 1)
  event/headers.go                            # header names, Header() (Task 2)
  event/metadata.go                           # Metadata, ParseMetadata (Task 2)
  event/permanent.go                          # Permanent, IsPermanent, Cause (Task 2)
  tracing/tracing.go                          # Capture / Extract W3C context (Task 2)
  schema/schema.go                            # goose Migrate (Task 3)
  schema/migrations/00001_outbox_and_inbox.sql
  producer/producer.go                        # producer client options (Task 4)
  outbox/row.go, outbox/repository.go         # rows and SQL (Task 4)
  outbox/publisher.go, outbox/relay.go        # publish, lock + mark sent (Task 4)
  outbox/dispatcher.go                        # bounded after-commit relay (Task 5)
  outbox/outbox.go                            # Config, New, InTx, Tx.Append, Run (Tasks 6, 7)
  inbox/inbox.go                              # FirstDelivery, Purge, RunPurger (Task 8)
  breaker/breaker.go                          # failsafe-go breaker with defaults (Task 9)
  consumer/process.go                         # Handler, RetryConfig, retries, DLT (Task 10)
  consumer/consumer.go                        # Config, New, Run, partition workers (Task 11)
  consumer/pause.go                           # PauseWhileOpen (Task 12)
.github/workflows/libs-go-messaging.yml       # CI (Task 14)
libs/java/messaging/...                       # DLT headers (Task 13)
```

---

### Task 1: Module scaffold, test kit and topic names

**Files:**
- Create: `libs/go/messaging/go.mod`
- Create: `libs/go/messaging/internal/testkit/testkit.go`
- Create: `libs/go/messaging/internal/testkit/testkit_test.go`
- Create: `libs/go/messaging/topics/topics.go`
- Create: `libs/go/messaging/topics/topics_test.go`

**Interfaces:**
- Produces, in package `testkit`:
  - `Main(m *testing.M)`
  - `NewDatabase(t testing.TB) *pgxpool.Pool`
  - `Brokers(t testing.TB) string`
  - `Client(t testing.TB, opts ...kgo.Opt) *kgo.Client`
  - `Topic(t testing.TB, prefix string) string`
  - `CreateTopics(t testing.TB, topics ...string)`
  - `ReadAll(t testing.TB, topic string, want int, timeout time.Duration) []*kgo.Record`
- Produces, in package `topics`:
  - `DLT(topic, group string) string`
  - `Redrive(topic, group string) string`
  - `Original(topic, group string) string`

- [ ] **Step 1: Create the module and fetch dependencies**

```bash
mkdir -p libs/go/messaging && cd libs/go/messaging
cat > go.mod <<'EOF'
module github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging

go 1.26.0
EOF
go get github.com/twmb/franz-go@v1.22.2 github.com/twmb/franz-go/pkg/kadm@v1.19.0 \
  github.com/failsafe-go/failsafe-go@v0.9.8 github.com/jackc/pgx/v5@v5.11.0 \
  github.com/pressly/goose/v3@v3.29.0 go.opentelemetry.io/otel@v1.47.0 \
  github.com/google/uuid@v1.6.0 google.golang.org/protobuf@v1.36.12 \
  github.com/testcontainers/testcontainers-go@v0.44.0 \
  github.com/testcontainers/testcontainers-go/modules/postgres@v0.44.0 \
  github.com/stretchr/testify@v1.12.1
```

Expected: `go: added …` lines. Run `go mod tidy` at the end of each task. Unused requirements are pruned until a later task imports them.

- [ ] **Step 2: Write the failing topic-name test**

`topics/topics_test.go`:

```go
package topics

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNames(t *testing.T) {
	require.Equal(t, "orders.v1.billing.dlt", DLT("orders.v1", "billing"))
	require.Equal(t, "orders.v1.billing.redrive", Redrive("orders.v1", "billing"))
	require.Equal(t, "orders.v1", Original("orders.v1.billing.redrive", "billing"))
	require.Equal(t, "orders.v1", Original("orders.v1", "billing"))
	require.Equal(t, "orders.v1.other.redrive", Original("orders.v1.other.redrive", "billing"))
}
```

Run: `go test ./topics/`. Expected: FAIL (`undefined: DLT`).

- [ ] **Step 3: Implement the topic names**

`topics/topics.go`:

```go
// Package topics names the per-consumer-group dead-letter and redrive topics (ADR-0055, ADR-0056).
package topics

import "strings"

// DLT returns the dead-letter topic of group for records from topic.
func DLT(topic, group string) string { return topic + "." + group + ".dlt" }

// Redrive returns the topic that replayed records of group are copied to.
func Redrive(topic, group string) string { return topic + "." + group + ".redrive" }

// Original returns the topic a record on group's redrive topic originally came from.
// Other topics are returned unchanged.
func Original(topic, group string) string {
	return strings.TrimSuffix(topic, "."+group+".redrive")
}
```

Run: `go test ./topics/`. Expected: PASS.

- [ ] **Step 4: Write the test kit**

`internal/testkit/testkit.go`:

```go
// Package testkit starts the Postgres and Kafka containers the library's tests share. Containers start
// on first use and are stopped by Main, so each test package pays only for what it uses.
package testkit

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The same images as deploy/compose.
const (
	PostgresImage = "postgres:18.6-alpine"
	KafkaImage    = "apache/kafka:4.4.0"
	kafkaStart    = "/tmp/testcontainers_start.sh"
)

var (
	mu      sync.Mutex
	pg      *postgres.PostgresContainer
	pgDSN   string
	kafka   testcontainers.Container
	brokers string
)

// Main runs the package's tests, then stops the containers they started. Call it from TestMain.
func Main(m *testing.M) {
	code := m.Run()
	ctx := context.Background()
	if pg != nil {
		_ = pg.Terminate(ctx)
	}
	if kafka != nil {
		_ = kafka.Terminate(ctx)
	}
	os.Exit(code)
}

// NewDatabase creates an empty database for the calling test and returns a pool connected to it.
func NewDatabase(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	dsn := postgresDSN(t)
	name := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "create database "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func postgresDSN(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if pg == nil {
		ctx := context.Background()
		c, err := postgres.Run(ctx, PostgresImage,
			postgres.WithDatabase("app"), postgres.WithUsername("app"), postgres.WithPassword("app"),
			postgres.BasicWaitStrategies())
		if err != nil {
			t.Fatalf("start postgres: %v", err)
		}
		dsn, err := c.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		pg, pgDSN = c, dsn
	}
	return pgDSN
}

// Brokers returns the address of the shared Kafka broker, starting it on first use.
func Brokers(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if kafka == nil {
		c, addr, err := startKafka(context.Background())
		if err != nil {
			t.Fatalf("start kafka: %v", err)
		}
		kafka, brokers = c, addr
	}
	return brokers
}

// startKafka runs apache/kafka as a single KRaft node. The advertised listener needs the mapped port,
// which is only known once the container runs, so the container waits for a script that exports it.
// testcontainers-go's kafka module only supports Confluent images.
func startKafka(ctx context.Context) (testcontainers.Container, string, error) {
	var addr string
	c, err := testcontainers.Run(ctx, KafkaImage,
		testcontainers.WithExposedPorts("9092/tcp"),
		testcontainers.WithEnv(map[string]string{
			"CLUSTER_ID":                                     "4L6g3nShT-eMCtK--X86sw",
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://:9092,BROKER://:9093,CONTROLLER://:9094",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "BROKER",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9094",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		}),
		testcontainers.WithEntrypoint("sh"),
		testcontainers.WithCmd("-c", "while [ ! -f "+kafkaStart+" ]; do sleep 0.1; done; . "+kafkaStart+"; exec /etc/kafka/docker/run"),
		testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{func(ctx context.Context, c testcontainers.Container) error {
				host, err := c.Host(ctx)
				if err != nil {
					return err
				}
				port, err := c.MappedPort(ctx, "9092/tcp")
				if err != nil {
					return err
				}
				addr = fmt.Sprintf("%s:%s", host, port.Port())
				script := fmt.Sprintf("export KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s,BROKER://localhost:9093\n", addr)
				if err := c.CopyToContainer(ctx, []byte(script), kafkaStart, 0o644); err != nil {
					return err
				}
				return wait.ForLog("Kafka Server started").WaitUntilReady(ctx, c)
			}},
		}),
	)
	return c, addr, err
}

// Client returns a client for the shared broker, closed when the test ends.
func Client(t testing.TB, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(Brokers(t))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// Topic creates a topic whose name is unique to the calling test and returns its name.
func Topic(t testing.TB, prefix string) string {
	t.Helper()
	name := prefix + "." + uuid.NewString()[:8]
	CreateTopics(t, name)
	return name
}

// CreateTopics creates topics with 3 partitions and replication factor 1 (ADR-0078).
func CreateTopics(t testing.TB, topics ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := kadm.NewClient(Client(t)).CreateTopics(ctx, 3, 1, nil, topics...)
	if err != nil {
		t.Fatalf("create topics: %v", err)
	}
	for _, r := range resp.Sorted() {
		if r.Err != nil {
			t.Fatalf("create topic %s: %v", r.Topic, r.Err)
		}
	}
}

// ReadAll reads topic from the start until want records arrive or timeout passes.
func ReadAll(t testing.TB, topic string, want int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	cl := Client(t, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var out []*kgo.Record
	for len(out) < want {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		fetches.EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}
```

`internal/testkit/testkit_test.go`:

```go
package testkit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { Main(m) }

func TestDatabaseAndBrokerWork(t *testing.T) {
	ctx := context.Background()
	pool := NewDatabase(t)
	var one int
	require.NoError(t, pool.QueryRow(ctx, "select 1").Scan(&one))

	topic := Topic(t, "smoke")
	require.NoError(t, Client(t).ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("v")}).FirstErr())
	require.Len(t, ReadAll(t, topic, 1, 30*time.Second), 1)
}
```

- [ ] **Step 5: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./topics/ ./internal/testkit/`

Expected: both packages `ok`. The test kit needs Docker; the first run pulls the images.

- [ ] **Step 6: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): module scaffold, test kit and topic names"
```

---

### Task 2: Event headers, metadata, permanent failures and trace context

**Files:**
- Create: `libs/go/messaging/event/headers.go`
- Create: `libs/go/messaging/event/metadata.go`
- Create: `libs/go/messaging/event/permanent.go`
- Create: `libs/go/messaging/event/event_test.go`
- Create: `libs/go/messaging/tracing/tracing.go`
- Create: `libs/go/messaging/tracing/tracing_test.go`

**Interfaces:**
- Produces, in package `event`:
  - the `Header*` constants listed below (event headers and `HeaderDLT*`), including `HeaderDLTPrefix = "dlt-"`;
  - `Header(r *kgo.Record, name string) (string, bool)`, which returns the last occurrence;
  - `type Metadata struct{ EventID uuid.UUID; EventType string; OccurredAt time.Time; Producer string }`;
  - `ParseMetadata(r *kgo.Record) (Metadata, error)`;
  - `Permanent(err error) error`;
  - `IsPermanent(err error) bool`;
  - `Cause(err error) error`.
- Produces, in package `tracing`:
  - `Capture(ctx context.Context) (traceparent, tracestate string)`
  - `Extract(ctx context.Context, r *kgo.Record) context.Context`

- [ ] **Step 1: Write the failing tests**

`event/event_test.go`:

```go
package event

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func record(headers ...string) *kgo.Record {
	r := &kgo.Record{Topic: "orders.v1"}
	for i := 0; i < len(headers); i += 2 {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: headers[i], Value: []byte(headers[i+1])})
	}
	return r
}

func TestHeaderReturnsTheLastOccurrence(t *testing.T) {
	v, ok := Header(record("a", "1", "a", "2"), "a")
	require.True(t, ok)
	require.Equal(t, "2", v)
	_, ok = Header(record(), "a")
	require.False(t, ok)
}

func TestParseMetadata(t *testing.T) {
	id := uuid.New()
	m, err := ParseMetadata(record(
		HeaderEventID, id.String(), HeaderEventType, "orders.v1.OrderPlaced",
		HeaderOccurredAt, "2026-10-23T09:00:00.123456Z", HeaderProducer, "orders"))
	require.NoError(t, err)
	require.Equal(t, id, m.EventID)
	require.Equal(t, "orders.v1.OrderPlaced", m.EventType)
	require.True(t, m.OccurredAt.Equal(time.Date(2026, 10, 23, 9, 0, 0, 123456000, time.UTC)))
	require.Equal(t, "orders", m.Producer)

	// Java's Instant.toString() omits a zero fraction.
	m, err = ParseMetadata(record(
		HeaderEventID, id.String(), HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.NoError(t, err)
	require.True(t, m.OccurredAt.Equal(time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)))
}

func TestMissingOrMalformedMetadataIsPermanent(t *testing.T) {
	_, err := ParseMetadata(record(HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))
	require.ErrorContains(t, err, `missing header "event-id"`)

	_, err = ParseMetadata(record(
		HeaderEventID, "not-a-uuid", HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))

	_, err = ParseMetadata(record(
		HeaderEventID, uuid.NewString(), HeaderEventType, "t", HeaderOccurredAt, "yesterday", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))
}

func TestPermanentClassification(t *testing.T) {
	base := errors.New("bad payload")
	require.True(t, IsPermanent(Permanent(base)))
	require.True(t, IsPermanent(fmt.Errorf("handling: %w", Permanent(base))))
	require.ErrorIs(t, Permanent(base), base)
	require.False(t, IsPermanent(base))
	require.False(t, IsPermanent(nil))
	require.Nil(t, Permanent(nil))

	err := proto.Unmarshal([]byte{0xff}, &wrapperspb.StringValue{})
	require.Error(t, err)
	require.True(t, IsPermanent(err), "a Protobuf parse error is permanent")

	require.Same(t, base, Cause(Permanent(base)))
	require.Same(t, base, Cause(base))
}
```

`tracing/tracing_test.go`:

```go
package tracing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func useTraceContext(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
}

func TestCaptureAndExtract(t *testing.T) {
	useTraceContext(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))

	traceparent, tracestate := Capture(ctx)
	require.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", traceparent)
	require.Empty(t, tracestate)

	r := &kgo.Record{Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(traceparent)}}}
	got := trace.SpanContextFromContext(Extract(context.Background(), r))
	require.Equal(t, traceID, got.TraceID())
	require.Equal(t, spanID, got.SpanID())
	require.True(t, got.IsRemote())
}

func TestCaptureWithoutASpanIsEmpty(t *testing.T) {
	useTraceContext(t)
	traceparent, tracestate := Capture(context.Background())
	require.Empty(t, traceparent)
	require.Empty(t, tracestate)
}
```

Run: `go test ./event/ ./tracing/`. Expected: FAIL (undefined identifiers).

- [ ] **Step 2: Implement `event`**

`event/headers.go`:

```go
// Package event holds the record header contract (ADR-0076, ADR-0093), event metadata and the
// permanent-failure marker (ADR-0036).
package event

import "github.com/twmb/franz-go/pkg/kgo"

// Event headers, set by the outbox publisher (ADR-0076).
const (
	HeaderEventID     = "event-id"
	HeaderEventType   = "event-type"
	HeaderOccurredAt  = "occurred-at"
	HeaderProducer    = "producer"
	HeaderTraceparent = "traceparent"
	HeaderTracestate  = "tracestate"
)

// Dead-letter headers, added when a record is dead-lettered (ADR-0093). Values are UTF-8 text.
const (
	HeaderDLTPrefix            = "dlt-"
	HeaderDLTOriginalTopic     = "dlt-original-topic"
	HeaderDLTOriginalPartition = "dlt-original-partition"
	HeaderDLTOriginalOffset    = "dlt-original-offset"
	HeaderDLTConsumerGroup     = "dlt-consumer-group"
	HeaderDLTErrorClass        = "dlt-error-class"
	HeaderDLTErrorMessage      = "dlt-error-message"
	HeaderDLTAttempts          = "dlt-attempts"
	HeaderDLTFailedAt          = "dlt-failed-at"
)

// Header returns the value of the last header named name.
func Header(r *kgo.Record, name string) (string, bool) {
	for i := len(r.Headers) - 1; i >= 0; i-- {
		if r.Headers[i].Key == name {
			return string(r.Headers[i].Value), true
		}
	}
	return "", false
}
```

`event/metadata.go`:

```go
package event

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Metadata is the event metadata carried in record headers (ADR-0076).
type Metadata struct {
	EventID    uuid.UUID
	EventType  string
	OccurredAt time.Time
	Producer   string
}

// ParseMetadata reads the event headers. Missing or malformed headers are permanent failures.
func ParseMetadata(r *kgo.Record) (Metadata, error) {
	var values [4]string
	for i, name := range []string{HeaderEventID, HeaderEventType, HeaderOccurredAt, HeaderProducer} {
		v, ok := Header(r, name)
		if !ok {
			return Metadata{}, Permanent(fmt.Errorf("missing header %q on %s", name, r.Topic))
		}
		values[i] = v
	}
	id, err := uuid.Parse(values[0])
	if err != nil {
		return Metadata{}, Permanent(fmt.Errorf("malformed header %q on %s: %w", HeaderEventID, r.Topic, err))
	}
	at, err := time.Parse(time.RFC3339Nano, values[2])
	if err != nil {
		return Metadata{}, Permanent(fmt.Errorf("malformed header %q on %s: %w", HeaderOccurredAt, r.Topic, err))
	}
	return Metadata{EventID: id, EventType: values[1], OccurredAt: at, Producer: values[3]}, nil
}
```

`event/permanent.go`:

```go
package event

import (
	"errors"

	"google.golang.org/protobuf/proto"
)

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as permanent: the consumer dead-letters the record without retrying (ADR-0036).
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or an error it wraps, was marked with Permanent or is a Protobuf
// parse error.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p) || errors.Is(err, proto.Error)
}

// Cause returns err without a top-level Permanent marker.
func Cause(err error) error {
	if p, ok := err.(*permanentError); ok {
		return p.err
	}
	return err
}
```

- [ ] **Step 3: Implement `tracing`**

`tracing/tracing.go`:

```go
// Package tracing carries W3C trace context through outbox rows and record headers (ADR-0068).
// It uses the global OpenTelemetry propagator, resolved on every call, so a service that sets up the
// SDK after building the library's components is not missed (ADR-0088). Services must install a
// propagator, for example otel.SetTextMapPropagator(propagation.TraceContext{}).
package tracing

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Capture returns the traceparent and tracestate of the span in ctx, or empty strings without one.
func Capture(ctx context.Context) (traceparent, tracestate string) {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent"), carrier.Get("tracestate")
}

// Extract returns ctx carrying the remote span context from the record's headers, if any.
func Extract(ctx context.Context, r *kgo.Record) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range r.Headers {
		carrier.Set(h.Key, string(h.Value))
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
```

- [ ] **Step 4: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./event/ ./tracing/`

Expected: PASS. If `IsPermanent` fails for the Protobuf case, check that `proto.Unmarshal` returned an error at all (input `0xff` is an incomplete varint tag), and do not weaken the assertion.

- [ ] **Step 5: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): event headers, metadata, permanent failures and trace context"
```

---

### Task 3: Library schema with its own goose history

**Files:**
- Create: `libs/go/messaging/schema/schema.go`
- Create: `libs/go/messaging/schema/migrations/00001_outbox_and_inbox.sql`
- Create: `libs/go/messaging/schema/schema_test.go`

**Interfaces:**
- Consumes: `testkit.Main`, `testkit.NewDatabase`.
- Produces: `schema.Migrate(ctx context.Context, pool *pgxpool.Pool) error` and `schema.HistoryTable = "goose_db_version_messaging"`.

- [ ] **Step 1: Write the failing tests**

`schema/schema_test.go`:

```go
package schema

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func tables(t *testing.T, pool *pgxpool.Pool) []string {
	rows, err := pool.Query(context.Background(),
		"select table_name from information_schema.tables where table_schema = 'public'")
	require.NoError(t, err)
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return names
}

func TestMigrateCreatesTheLibraryTablesWithItsOwnHistory(t *testing.T) {
	pool := testkit.NewDatabase(t)
	require.NoError(t, Migrate(context.Background(), pool))

	got := tables(t, pool)
	require.Subset(t, got, []string{"outbox_events", "processed_events", HistoryTable})
	require.NotContains(t, got, "goose_db_version")
}

func TestMigrateAgainIsANoOp(t *testing.T) {
	ctx := context.Background()
	pool := testkit.NewDatabase(t)
	require.NoError(t, Migrate(ctx, pool))
	count := func() (n int) {
		require.NoError(t, pool.QueryRow(ctx, "select count(*) from "+HistoryTable).Scan(&n))
		return n
	}
	before := count()

	require.NoError(t, Migrate(ctx, pool))
	require.Equal(t, before, count())
}

func TestServiceMigrationsThenLibraryMigrations(t *testing.T) {
	ctx := context.Background()
	pool := testkit.NewDatabase(t)
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	service := fstest.MapFS{"00001_service.sql": {Data: []byte(
		"-- +goose Up\ncreate table service_things (id bigint primary key);\n-- +goose Down\ndrop table service_things;\n")}}
	p, err := goose.NewProvider(goose.DialectPostgres, db, service, goose.WithDisableGlobalRegistry(true))
	require.NoError(t, err)
	_, err = p.Up(ctx)
	require.NoError(t, err)

	require.NoError(t, Migrate(ctx, pool))

	require.Subset(t, tables(t, pool), []string{
		"service_things", "goose_db_version", "outbox_events", "processed_events", HistoryTable})
}
```

Run: `go test ./schema/`. Expected: FAIL (`undefined: Migrate`).

- [ ] **Step 2: Write the migration**

`schema/migrations/00001_outbox_and_inbox.sql` contains the Java library's DDL verbatim, between goose markers:

```sql
-- +goose Up
-- Transactional outbox (ADR-0034, ADR-0081, ADR-0084)
CREATE TABLE outbox_events (
    id           bigserial    PRIMARY KEY,
    event_id     uuid         NOT NULL UNIQUE,
    topic        text         NOT NULL,
    message_key  text         NOT NULL,
    event_type   text         NOT NULL,
    payload      bytea        NOT NULL,
    occurred_at  timestamptz  NOT NULL,
    traceparent  text,
    tracestate   text,
    created_at   timestamptz  NOT NULL DEFAULT now(),
    sent_at      timestamptz
);

-- Sweeper: unsent rows by age. Purge: sent rows by sent_at.
CREATE INDEX outbox_events_unsent_idx ON outbox_events (created_at) WHERE sent_at IS NULL;
CREATE INDEX outbox_events_sent_idx   ON outbox_events (sent_at)    WHERE sent_at IS NOT NULL;

-- Inbox for idempotent database side effects (ADR-0035, ADR-0085)
CREATE TABLE processed_events (
    consumer_group  text         NOT NULL,
    event_id        uuid         NOT NULL,
    processed_at    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);

-- +goose Down
DROP TABLE processed_events;
DROP TABLE outbox_events;
```

- [ ] **Step 3: Implement `Migrate`**

`schema/schema.go`:

```go
// Package schema applies the library's tables with goose, tracking them in a history table of their
// own so the library's versions never collide with a service's (ADR-0087, ADR-0092).
package schema

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

// HistoryTable is goose's version table for the library's migrations.
const HistoryTable = "goose_db_version_messaging"

// Migrate applies the library's migrations. Services run their own migrations first (ADR-0088).
// A Postgres advisory lock serialises instances that start at the same time.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool) // closing it does not close the pool
	defer db.Close()
	fsys, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys,
		goose.WithTableName(HistoryTable),
		goose.WithSessionLocker(locker),
		goose.WithDisableGlobalRegistry(true))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("messaging schema: %w", err)
	}
	return nil
}
```

- [ ] **Step 4: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./schema/`. Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): library schema with its own goose history table"
```

---
### Task 4: Producer options and publishing outbox rows

**Files:**
- Create: `libs/go/messaging/producer/producer.go`
- Create: `libs/go/messaging/producer/producer_test.go`
- Create: `libs/go/messaging/outbox/row.go`
- Create: `libs/go/messaging/outbox/repository.go`
- Create: `libs/go/messaging/outbox/publisher.go`
- Create: `libs/go/messaging/outbox/relay.go`
- Create: `libs/go/messaging/outbox/helpers_test.go`
- Create: `libs/go/messaging/outbox/relay_test.go`

**Interfaces:**
- Consumes:
  - from `testkit`: `Main`, `NewDatabase`, `Client`, `Topic`, `ReadAll`;
  - `schema.Migrate`;
  - from `event`: the `Header*` constants and `Header`.
- Produces, in package `producer`:
  - `type Config struct{ DeliveryTimeout, RequestTimeout time.Duration }`
  - `DefaultConfig() Config`
  - `Options(cfg Config) []kgo.Opt`
- Produces, in package `outbox`:
  - `type Row struct{ ID int64; EventID uuid.UUID; Topic, Key, EventType string; Payload []byte; OccurredAt time.Time; Traceparent, Tracestate string }`
  - `NewPublisher(client *kgo.Client, producerName string, ackTimeout time.Duration, log *slog.Logger) *Publisher`
  - `(*Publisher).Publish(ctx context.Context, rows []Row) []int64`
  - `NewRelay(pool *pgxpool.Pool, publisher *Publisher) *Relay`
  - `(*Relay).Relay(ctx context.Context, ids []int64) (int, error)`
  - `(*Relay).Sweep(ctx context.Context, grace time.Duration, batchSize int) (int, error)`
  - unexported, for Tasks 6–7: `querier`, `insert`, `purgeSentBefore`

- [ ] **Step 1: Write the failing producer test**

`producer/producer_test.go`:

```go
package producer

import (
	"context"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestOptionsProduceWithAcksAllAndMurmur2Keys(t *testing.T) {
	ctx := context.Background()
	topic := testkit.Topic(t, "producer")
	cl := testkit.Client(t, Options(DefaultConfig())...)

	for _, key := range []string{"video-1", "video-2", "video-3", "video-4"} {
		r := &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte("v")}
		require.NoError(t, cl.ProduceSync(ctx, r).FirstErr())
		want := kgo.StickyKeyPartitioner(nil).ForTopic(topic).Partition(r, 3)
		require.Equal(t, int32(want), r.Partition, key)
	}
	require.Equal(t, kgo.AllISRAcks(), cl.OptValue(kgo.RequiredAcks))
}
```

Run: `go test ./producer/`. Expected: FAIL (`undefined: Options`).

- [ ] **Step 2: Implement the producer options**

`producer/producer.go`:

```go
// Package producer configures franz-go clients that publish events (ADR-0083).
package producer

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Config holds the producer timeouts (ADR-0086).
type Config struct {
	DeliveryTimeout time.Duration // how long a record may take to be acknowledged, retries included
	RequestTimeout  time.Duration // how long a broker may take to answer one produce request
}

// DefaultConfig returns the ADR-0086 values.
func DefaultConfig() Config {
	return Config{DeliveryTimeout: 30 * time.Second, RequestTimeout: 10 * time.Second}
}

// Options returns client options for an idempotent (franz-go's default), acks=all, zstd producer that
// partitions keys with murmur2 like the Java producers. Add the service's own options (seed brokers,
// TLS, SASL, client ID) alongside them.
func Options(cfg Config) []kgo.Opt {
	return []kgo.Opt{
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProduceRequestTimeout(cfg.RequestTimeout),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	}
}
```

Run: `go mod tidy && go test -count=1 ./producer/`. Expected: PASS.

- [ ] **Step 3: Write the failing relay tests**

`outbox/helpers_test.go`:

```go
package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var ctx = context.Background()

// newDB returns a fresh database with the library's tables.
func newDB(t *testing.T) *pgxpool.Pool {
	pool := testkit.NewDatabase(t)
	require.NoError(t, schema.Migrate(ctx, pool))
	return pool
}

func newRow(topic, key string) Row {
	return Row{EventID: uuid.New(), Topic: topic, Key: key, EventType: "test.Event",
		Payload: []byte("payload-" + key), OccurredAt: time.Now().UTC().Truncate(time.Microsecond)}
}

func insertRow(t *testing.T, pool *pgxpool.Pool, r Row) int64 {
	id, err := insert(ctx, pool, r)
	require.NoError(t, err)
	return id
}

func sentAt(t *testing.T, pool *pgxpool.Pool, id int64) *time.Time {
	var at *time.Time
	require.NoError(t, pool.QueryRow(ctx, "select sent_at from outbox_events where id = $1", id).Scan(&at))
	return at
}

func producerClient(t *testing.T) *kgo.Client {
	return testkit.Client(t, producer.Options(producer.DefaultConfig())...)
}
```

`outbox/relay_test.go`:

```go
package outbox

import (
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRelayPublishesWithHeadersAndMarksSent(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	row := newRow(topic, "video-1")
	row.Traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	id := insertRow(t, pool, row)
	relay := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil))

	n, err := relay.Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Equal(t, 1, n)

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	r := recs[0]
	header := func(name string) string { v, _ := event.Header(r, name); return v }
	require.Equal(t, "video-1", string(r.Key))
	require.Equal(t, row.Payload, r.Value)
	require.Equal(t, row.EventID.String(), header(event.HeaderEventID))
	require.Equal(t, "test.Event", header(event.HeaderEventType))
	require.Equal(t, "video", header(event.HeaderProducer))
	require.Equal(t, row.Traceparent, header(event.HeaderTraceparent))
	_, hasState := event.Header(r, event.HeaderTracestate)
	require.False(t, hasState, "empty tracestate is not sent")
	at, err := time.Parse(time.RFC3339Nano, header(event.HeaderOccurredAt))
	require.NoError(t, err)
	require.True(t, at.Equal(row.OccurredAt))
	require.NotNil(t, sentAt(t, pool, id))

	n, err = relay.Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Zero(t, n, "a sent row is not published again")
}

func TestRelaySkipsRowsLockedByAnotherRelay(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	id := insertRow(t, pool, newRow(topic, "video-1"))
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "select id from outbox_events where id = $1 for update", id)
	require.NoError(t, err)

	n, err := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)).Relay(ctx, []int64{id})
	require.NoError(t, err)
	require.Zero(t, n)
	require.Nil(t, sentAt(t, pool, id))
}

func TestSweepPublishesOnlyRowsOlderThanTheGracePeriod(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	old := insertRow(t, pool, newRow(topic, "video-1"))
	fresh := insertRow(t, pool, newRow(topic, "video-2"))
	_, err := pool.Exec(ctx, "update outbox_events set created_at = now() - interval '1 minute' where id = $1", old)
	require.NoError(t, err)

	n, err := NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)).Sweep(ctx, 10*time.Second, 100)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NotNil(t, sentAt(t, pool, old))
	require.Nil(t, sentAt(t, pool, fresh))
}

// ADR-0088: the acknowledged IDs are the prefix before the first failure, even if later rows got through.
func TestPublishStopsAtTheFirstFailure(t *testing.T) {
	topic := testkit.Topic(t, "outbox")
	cl := testkit.Client(t, producer.Options(producer.Config{DeliveryTimeout: 5 * time.Second, RequestTimeout: 2 * time.Second})...)
	rows := []Row{newRow(topic, "a"), newRow("missing."+uuid.NewString()[:8], "b"), newRow(topic, "c")}
	for i := range rows {
		rows[i].ID = int64(i + 1)
	}

	start := time.Now()
	acked := NewPublisher(cl, "video", 15*time.Second, nil).Publish(ctx, rows)

	require.Equal(t, []int64{1}, acked)
	require.Less(t, time.Since(start), 15*time.Second)
}

// With Kafka unreachable, a batch costs at most one ack timeout, not one per row.
func TestPublishIsBoundedWhenKafkaIsUnreachable(t *testing.T) {
	opts := append(producer.Options(producer.Config{DeliveryTimeout: 2 * time.Second, RequestTimeout: time.Second}),
		kgo.SeedBrokers("localhost:1"))
	cl, err := kgo.NewClient(opts...)
	require.NoError(t, err)
	defer cl.Close()
	rows := make([]Row, 4)
	for i := range rows {
		rows[i] = newRow("unreachable", "k")
		rows[i].ID = int64(i + 1)
	}

	start := time.Now()
	acked := NewPublisher(cl, "video", 3*time.Second, nil).Publish(ctx, rows)

	require.Empty(t, acked)
	require.Less(t, time.Since(start), 6*time.Second)
}
```

Run: `go test ./outbox/`. Expected: FAIL (undefined identifiers).

- [ ] **Step 4: Implement rows and SQL**

`outbox/row.go`:

```go
// Package outbox implements the transactional outbox (ADR-0034, ADR-0081–0084, ADR-0091).
package outbox

import (
	"time"

	"github.com/google/uuid"
)

// Row is one outbox_events row.
type Row struct {
	ID          int64
	EventID     uuid.UUID
	Topic       string
	Key         string
	EventType   string
	Payload     []byte
	OccurredAt  time.Time
	Traceparent string // empty when there was no span
	Tracestate  string
}
```

`outbox/repository.go`:

```go
package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// querier is satisfied by *pgxpool.Pool and pgx.Tx.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const rowColumns = `id, event_id, topic, message_key, event_type, payload, occurred_at,
	coalesce(traceparent, ''), coalesce(tracestate, '')`

func insert(ctx context.Context, q querier, r Row) (int64, error) {
	var id int64
	err := q.QueryRow(ctx, `
		insert into outbox_events
		  (event_id, topic, message_key, event_type, payload, occurred_at, traceparent, tracestate)
		values ($1, $2, $3, $4, $5, $6, $7, $8)
		returning id`,
		r.EventID, r.Topic, r.Key, r.EventType, r.Payload, r.OccurredAt, nullable(r.Traceparent), nullable(r.Tracestate),
	).Scan(&id)
	return id, err
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func scanRow(row pgx.CollectableRow) (Row, error) {
	var r Row
	err := row.Scan(&r.ID, &r.EventID, &r.Topic, &r.Key, &r.EventType, &r.Payload, &r.OccurredAt,
		&r.Traceparent, &r.Tracestate)
	return r, err
}

// lockUnsentByIDs locks the given rows if they are unsent and not locked by another relay (ADR-0081).
func lockUnsentByIDs(ctx context.Context, q querier, ids []int64) ([]Row, error) {
	rows, err := q.Query(ctx, `select `+rowColumns+` from outbox_events
		where id = any($1) and sent_at is null
		order by id
		for update skip locked`, ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

// lockSweepBatch locks the oldest unsent rows created before the cutoff, skipping rows locked elsewhere.
func lockSweepBatch(ctx context.Context, q querier, createdBefore time.Time, limit int) ([]Row, error) {
	rows, err := q.Query(ctx, `select `+rowColumns+` from outbox_events
		where sent_at is null and created_at < $1
		order by created_at
		limit $2
		for update skip locked`, createdBefore, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

func markSent(ctx context.Context, q querier, ids []int64, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := q.Exec(ctx, `update outbox_events set sent_at = $1 where id = any($2)`, at, ids)
	return err
}

// purgeSentBefore deletes up to limit sent rows older than the cutoff. Unsent rows are never purged (ADR-0084).
func purgeSentBefore(ctx context.Context, q querier, cutoff time.Time, limit int) (int64, error) {
	tag, err := q.Exec(ctx, `delete from outbox_events where id in (
		select id from outbox_events where sent_at is not null and sent_at < $1 limit $2)`, cutoff, limit)
	return tag.RowsAffected(), err
}
```

- [ ] **Step 5: Implement the publisher and relay**

`outbox/publisher.go`:

```go
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Publisher sends outbox rows to Kafka with the event headers (ADR-0076).
type Publisher struct {
	client       *kgo.Client
	producerName string
	ackTimeout   time.Duration
	log          *slog.Logger
}

// NewPublisher publishes through client, which must be built with producer.Options. producerName is
// the value of the producer header.
func NewPublisher(client *kgo.Client, producerName string, ackTimeout time.Duration, log *slog.Logger) *Publisher {
	if log == nil {
		log = slog.Default()
	}
	return &Publisher{client: client, producerName: producerName, ackTimeout: ackTimeout, log: log}
}

// Publish sends the rows in order and returns the IDs Kafka acknowledged, which are always a prefix of
// rows. It stops at the first failure or when the ack timeout passes; the remaining rows stay unsent for
// a later sweep (ADR-0088).
func (p *Publisher) Publish(ctx context.Context, rows []Row) []int64 {
	if len(rows) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, p.ackTimeout)
	defer cancel() // fails records still buffered after an early stop
	results := make([]chan error, len(rows))
	for i, row := range rows {
		done := make(chan error, 1)
		results[i] = done
		p.client.Produce(ctx, p.record(row), func(_ *kgo.Record, err error) { done <- err })
	}
	acked := make([]int64, 0, len(rows))
	for i, done := range results {
		var err error
		select {
		case err = <-done:
		case <-ctx.Done():
			err = ctx.Err()
		}
		if err != nil {
			p.log.Warn("outbox batch stopped; the remaining rows stay unsent",
				"acknowledged", len(acked), "rows", len(rows), "error", err)
			return acked
		}
		acked = append(acked, rows[i].ID)
	}
	return acked
}

func (p *Publisher) record(r Row) *kgo.Record {
	headers := []kgo.RecordHeader{
		{Key: event.HeaderEventID, Value: []byte(r.EventID.String())},
		{Key: event.HeaderEventType, Value: []byte(r.EventType)},
		{Key: event.HeaderOccurredAt, Value: []byte(r.OccurredAt.UTC().Format(time.RFC3339Nano))},
		{Key: event.HeaderProducer, Value: []byte(p.producerName)},
	}
	if r.Traceparent != "" {
		headers = append(headers, kgo.RecordHeader{Key: event.HeaderTraceparent, Value: []byte(r.Traceparent)})
	}
	if r.Tracestate != "" {
		headers = append(headers, kgo.RecordHeader{Key: event.HeaderTracestate, Value: []byte(r.Tracestate)})
	}
	return &kgo.Record{Topic: r.Topic, Key: []byte(r.Key), Value: r.Payload, Headers: headers}
}
```

`outbox/relay.go`:

```go
package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Relay locks unsent rows, publishes them and marks the acknowledged ones sent, in one short transaction.
type Relay struct {
	pool      *pgxpool.Pool
	publisher *Publisher
	now       func() time.Time
}

func NewRelay(pool *pgxpool.Pool, publisher *Publisher) *Relay {
	return &Relay{pool: pool, publisher: publisher, now: time.Now}
}

// Relay publishes the given rows unless they are already sent or locked by another relay, and returns
// how many were sent.
func (r *Relay) Relay(ctx context.Context, ids []int64) (int, error) {
	return r.publishLocked(ctx, func(tx pgx.Tx) ([]Row, error) { return lockUnsentByIDs(ctx, tx, ids) })
}

// Sweep publishes up to batchSize unsent rows created more than grace ago (ADR-0081).
func (r *Relay) Sweep(ctx context.Context, grace time.Duration, batchSize int) (int, error) {
	return r.publishLocked(ctx, func(tx pgx.Tx) ([]Row, error) {
		return lockSweepBatch(ctx, tx, r.now().Add(-grace), batchSize)
	})
}

func (r *Relay) publishLocked(ctx context.Context, lock func(pgx.Tx) ([]Row, error)) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // no-op after commit
	rows, err := lock(tx)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, tx.Commit(ctx)
	}
	acked := r.publisher.Publish(ctx, rows)
	if err := markSent(ctx, tx, acked, r.now()); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(acked), nil
}
```

- [ ] **Step 6: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./producer/ ./outbox/`

Expected: PASS. In `TestPublishStopsAtTheFirstFailure`, the record for the missing topic fails once franz-go gives up loading its metadata (unknown topic), or at the 5 s delivery timeout.

- [ ] **Step 7: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): producer options and publishing outbox rows"
```

---

### Task 5: Dispatching committed rows on a bounded pool

**Files:**
- Create: `libs/go/messaging/outbox/dispatcher.go`
- Create: `libs/go/messaging/outbox/dispatcher_test.go`

**Interfaces:**
- Consumes: `NewRelay` and `(*Relay).Relay` from Task 4, plus the test helpers.
- Produces:
  - `NewDispatcher(relay *Relay, workers, capacity int, log *slog.Logger) *Dispatcher`
  - `(*Dispatcher).Submit(ids []int64) bool`
  - `(*Dispatcher).Run(ctx context.Context)`

- [ ] **Step 1: Write the failing tests**

`outbox/dispatcher_test.go`:

```go
package outbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/stretchr/testify/require"
)

func TestSubmittedRowsArePublished(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	id := insertRow(t, pool, newRow(topic, "video-1"))
	d := NewDispatcher(NewRelay(pool, NewPublisher(producerClient(t), "video", 10*time.Second, nil)), 2, 10, nil)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { d.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	require.True(t, d.Submit([]int64{id}))

	require.Eventually(t, func() bool { return sentAt(t, pool, id) != nil }, 30*time.Second, 50*time.Millisecond)
}

func TestSubmitLeavesRowsForTheSweeperWhenTheQueueIsFull(t *testing.T) {
	d := NewDispatcher(nil, 1, 1, nil) // not running, so nothing drains the queue

	require.True(t, d.Submit([]int64{1}))
	require.False(t, d.Submit([]int64{2}))
}
```

Run: `go test ./outbox/ -run 'Submit'`. Expected: FAIL (`undefined: NewDispatcher`).

- [ ] **Step 2: Implement the dispatcher**

`outbox/dispatcher.go`:

```go
package outbox

import (
	"context"
	"log/slog"
	"sync"
)

// Dispatcher relays rows right after their transaction commits, on a bounded pool of goroutines.
// When its queue is full the rows are left for the sweeper (ADR-0082, ADR-0086).
type Dispatcher struct {
	relay   *Relay
	workers int
	queue   chan []int64
	log     *slog.Logger
}

func NewDispatcher(relay *Relay, workers, capacity int, log *slog.Logger) *Dispatcher {
	if log == nil {
		log = slog.Default()
	}
	return &Dispatcher{relay: relay, workers: workers, queue: make(chan []int64, capacity), log: log}
}

// Submit queues the IDs without blocking and reports whether they were accepted.
func (d *Dispatcher) Submit(ids []int64) bool {
	select {
	case d.queue <- ids:
		return true
	default:
		d.log.Debug("outbox dispatch queue full; rows left for the sweeper", "rows", len(ids))
		return false
	}
}

// Run relays queued rows until ctx is done. Rows still queued then are left for the sweeper.
func (d *Dispatcher) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range d.workers {
		wg.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case ids := <-d.queue:
					if _, err := d.relay.Relay(ctx, ids); err != nil && ctx.Err() == nil {
						d.log.Warn("outbox dispatch failed; rows left for the sweeper", "rows", len(ids), "error", err)
					}
				}
			}
		})
	}
	wg.Wait()
}
```

- [ ] **Step 3: Run the tests**

Run: `go vet ./... && go test -count=1 ./outbox/`. Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): bounded after-commit dispatcher"
```

---

### Task 6: Appending events inside the caller's transaction

**Files:**
- Create: `libs/go/messaging/outbox/outbox.go`
- Create: `libs/go/messaging/outbox/outbox_test.go`

**Interfaces:**
- Consumes:
  - from Tasks 4 and 5: `NewPublisher`, `NewRelay`, `NewDispatcher`, `insert`;
  - `tracing.Capture`.
- Produces:
  - `type Config struct{ SweepInterval, GracePeriod time.Duration; BatchSize, PublisherWorkers, QueueCapacity int; AckTimeout, PurgeInterval, PurgeInitialDelay, Retention time.Duration }`
  - `DefaultConfig() Config`
  - `New(pool *pgxpool.Pool, client *kgo.Client, producerName string, cfg Config, log *slog.Logger) *Outbox`
  - `(*Outbox).InTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error`
  - `type Tx struct{ pgx.Tx; … }` and `(*Tx).Append(ctx context.Context, topic, key string, msg proto.Message) (uuid.UUID, error)`
  - `(*Outbox).Run(ctx context.Context)`

- [ ] **Step 1: Write the failing tests**

`outbox/outbox_test.go`:

```go
package outbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// quietConfig keeps the sweeper and purger out of the way, so anything published came from the dispatcher.
func quietConfig() Config {
	cfg := DefaultConfig()
	cfg.SweepInterval = time.Hour
	cfg.PurgeInitialDelay = time.Hour
	return cfg
}

func runInBackground(t *testing.T, o *Outbox) {
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { o.Run(runCtx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func countRows(t *testing.T, pool *pgxpool.Pool) (n int) {
	require.NoError(t, pool.QueryRow(ctx, "select count(*) from outbox_events").Scan(&n))
	return n
}

func TestEventsArePublishedRightAfterCommit(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	o := New(pool, producerClient(t), "video", quietConfig(), nil)
	runInBackground(t, o)

	var eventID uuid.UUID
	err := o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Exec(ctx, "create table videos (id text primary key)"); err != nil {
			return err
		}
		var err error
		eventID, err = tx.Append(ctx, topic, "video-1", wrapperspb.String("hello"))
		return err
	})
	require.NoError(t, err)

	recs := testkit.ReadAll(t, topic, 1, 30*time.Second)
	require.Len(t, recs, 1)
	id, _ := event.Header(recs[0], event.HeaderEventID)
	eventType, _ := event.Header(recs[0], event.HeaderEventType)
	require.Equal(t, eventID.String(), id)
	require.Equal(t, "google.protobuf.StringValue", eventType)
	require.Equal(t, "video-1", string(recs[0].Key))
	var got wrapperspb.StringValue
	require.NoError(t, proto.Unmarshal(recs[0].Value, &got))
	require.Equal(t, "hello", got.GetValue())
}

func TestAFailedTransactionLeavesNoEvent(t *testing.T) {
	pool := newDB(t)
	o := New(pool, producerClient(t), "video", quietConfig(), nil)
	boom := errors.New("boom")

	err := o.InTx(ctx, func(ctx context.Context, tx *Tx) error {
		if _, err := tx.Append(ctx, "any.topic", "video-1", wrapperspb.String("x")); err != nil {
			return err
		}
		return boom
	})

	require.ErrorIs(t, err, boom)
	require.Zero(t, countRows(t, pool))
}

func TestAppendStoresTheCurrentTraceContext(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	spanCtx := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))
	pool := newDB(t)
	o := New(pool, producerClient(t), "video", quietConfig(), nil)

	require.NoError(t, o.InTx(spanCtx, func(ctx context.Context, tx *Tx) error {
		_, err := tx.Append(ctx, "any.topic", "video-1", wrapperspb.String("x"))
		return err
	}))

	var traceparent string
	require.NoError(t, pool.QueryRow(ctx, "select traceparent from outbox_events").Scan(&traceparent))
	require.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", traceparent)
}
```

Run: `go test ./outbox/ -run 'Commit|Failed|Trace'`. Expected: FAIL (`undefined: New`).

- [ ] **Step 2: Implement the outbox**

`outbox/outbox.go`:

```go
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/tracing"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// Config holds the outbox settings (ADR-0086, ADR-0088).
type Config struct {
	SweepInterval     time.Duration // how often the sweeper runs
	GracePeriod       time.Duration // how old an unsent row must be before the sweeper takes it
	BatchSize         int           // rows per sweep transaction
	PublisherWorkers  int           // dispatcher goroutines
	QueueCapacity     int           // dispatcher queue; when full, rows wait for the sweeper
	AckTimeout        time.Duration // longest wait for one batch's acknowledgements
	PurgeInterval     time.Duration
	PurgeInitialDelay time.Duration
	Retention         time.Duration // sent rows older than this are purged
}

// DefaultConfig returns the ADR-0086 and ADR-0088 values.
func DefaultConfig() Config {
	return Config{
		SweepInterval:     5 * time.Second,
		GracePeriod:       10 * time.Second,
		BatchSize:         100,
		PublisherWorkers:  4,
		QueueCapacity:     1000,
		AckTimeout:        35 * time.Second, // the producer's 30 s delivery timeout plus a margin
		PurgeInterval:     time.Hour,
		PurgeInitialDelay: time.Minute,
		Retention:         72 * time.Hour,
	}
}

// Outbox writes events in the caller's transaction and publishes them after commit (ADR-0034, ADR-0091).
type Outbox struct {
	pool       *pgxpool.Pool
	cfg        Config
	log        *slog.Logger
	relay      *Relay
	dispatcher *Dispatcher
	now        func() time.Time
}

// New builds the outbox. client must be built with producer.Options; producerName is the value of the
// producer header (the deployable's name). Call Run for the life of the service.
func New(pool *pgxpool.Pool, client *kgo.Client, producerName string, cfg Config, log *slog.Logger) *Outbox {
	if log == nil {
		log = slog.Default()
	}
	relay := NewRelay(pool, NewPublisher(client, producerName, cfg.AckTimeout, log))
	return &Outbox{
		pool:       pool,
		cfg:        cfg,
		log:        log,
		relay:      relay,
		dispatcher: NewDispatcher(relay, cfg.PublisherWorkers, cfg.QueueCapacity, log),
		now:        time.Now,
	}
}

// Tx is the caller's transaction. Change state with its pgx.Tx methods and record events with Append.
type Tx struct {
	pgx.Tx
	o   *Outbox
	ids []int64
}

// Append writes an event to the outbox in this transaction and returns its event ID. key is the entity
// ID, which decides the partition (ADR-0033).
func (t *Tx) Append(ctx context.Context, topic, key string, msg proto.Message) (uuid.UUID, error) {
	payload, err := proto.Marshal(msg)
	if err != nil {
		return uuid.Nil, err
	}
	traceparent, tracestate := tracing.Capture(ctx)
	row := Row{
		EventID:     uuid.New(),
		Topic:       topic,
		Key:         key,
		EventType:   string(msg.ProtoReflect().Descriptor().FullName()),
		Payload:     payload,
		OccurredAt:  t.o.now().UTC(),
		Traceparent: traceparent,
		Tracestate:  tracestate,
	}
	id, err := insert(ctx, t.Tx, row)
	if err != nil {
		return uuid.Nil, err
	}
	t.ids = append(t.ids, id)
	return row.EventID, nil
}

// InTx runs fn in a new transaction and commits it if fn succeeds, otherwise rolls it back. After a
// successful commit, the events appended in it are handed to the dispatcher for immediate publishing.
// The caller can respond as soon as InTx returns (ADR-0082).
func (o *Outbox) InTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) error {
	ptx, err := o.pool.Begin(ctx)
	if err != nil {
		return err
	}
	tx := &Tx{Tx: ptx, o: o}
	if err := fn(ctx, tx); err != nil {
		_ = ptx.Rollback(ctx)
		return err
	}
	if err := ptx.Commit(ctx); err != nil {
		return err
	}
	if len(tx.ids) > 0 {
		o.dispatcher.Submit(tx.ids)
	}
	return nil
}

// Run publishes committed events until ctx is done.
func (o *Outbox) Run(ctx context.Context) {
	o.dispatcher.Run(ctx)
}
```

- [ ] **Step 3: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./outbox/`. Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): append events in the caller's transaction and publish after commit"
```

---

### Task 7: Sweeper and purge

**Files:**
- Create: `libs/go/messaging/internal/periodic/periodic.go`
- Create: `libs/go/messaging/internal/periodic/periodic_test.go`
- Modify: `libs/go/messaging/outbox/outbox.go` (`Run`, plus the new `sweep` and `purge` methods)
- Create: `libs/go/messaging/outbox/sweep_test.go`

**Interfaces:**
- Produces: `periodic.Run(ctx context.Context, name string, initialDelay, interval time.Duration, fn func(context.Context) error, log *slog.Logger)`. `inbox` uses it in Task 8.
- `(*Outbox).Run` now also runs the sweeper and the purger.

- [ ] **Step 1: Write the failing tests**

`internal/periodic/periodic_test.go`:

```go
package periodic

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRunWaitsForTheInitialDelayThenRepeats(t *testing.T) {
	var runs atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Run(ctx, "t", 300*time.Millisecond, 20*time.Millisecond,
		func(context.Context) error { runs.Add(1); return nil }, slog.Default())

	time.Sleep(150 * time.Millisecond)
	require.Zero(t, runs.Load())
	require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
}

func TestRunKeepsGoingAfterErrors(t *testing.T) {
	var runs atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go Run(ctx, "t", 10*time.Millisecond, 10*time.Millisecond,
		func(context.Context) error { runs.Add(1); return errors.New("boom") }, slog.Default())

	require.Eventually(t, func() bool { return runs.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
}

func TestRunReturnsWhenTheContextIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		Run(ctx, "t", time.Hour, time.Hour, func(context.Context) error { return nil }, slog.Default())
		close(done)
	}()

	cancel()
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 5*time.Second, 10*time.Millisecond)
}
```

`outbox/sweep_test.go`:

```go
package outbox

import (
	"slices"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestTheSweeperPublishesRowsTheDispatcherMissed(t *testing.T) {
	pool := newDB(t)
	topic := testkit.Topic(t, "outbox")
	cfg := quietConfig()
	cfg.SweepInterval = 100 * time.Millisecond
	cfg.GracePeriod = 0
	o := New(pool, producerClient(t), "video", cfg, nil)
	id := insertRow(t, pool, newRow(topic, "video-1")) // written but never dispatched

	runInBackground(t, o)

	require.Eventually(t, func() bool { return sentAt(t, pool, id) != nil }, 30*time.Second, 50*time.Millisecond)
}

func TestPurgeDeletesOnlyOldSentRows(t *testing.T) {
	pool := newDB(t)
	o := New(pool, producerClient(t), "video", quietConfig(), nil)
	oldSent := insertRow(t, pool, newRow("t", "a"))
	newSent := insertRow(t, pool, newRow("t", "b"))
	oldUnsent := insertRow(t, pool, newRow("t", "c"))
	_, err := pool.Exec(ctx, `update outbox_events set sent_at = now() - interval '4 days' where id = $1`, oldSent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `update outbox_events set sent_at = now() where id = $1`, newSent)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `update outbox_events set created_at = now() - interval '4 days' where id = $1`, oldUnsent)
	require.NoError(t, err)

	require.NoError(t, o.purge(ctx))

	rows, err := pool.Query(ctx, "select id from outbox_events")
	require.NoError(t, err)
	left, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	slices.Sort(left)
	require.Equal(t, []int64{newSent, oldUnsent}, left)
}
```

Run: `go test ./internal/periodic/ ./outbox/`. Expected: FAIL (`undefined: Run` in periodic, `o.purge undefined`).

- [ ] **Step 2: Implement `periodic`**

`internal/periodic/periodic.go`:

```go
// Package periodic runs a function on a fixed delay.
package periodic

import (
	"context"
	"log/slog"
	"time"
)

// Run calls fn after initialDelay and then interval after each run finishes, until ctx is done. Errors
// are logged and the next run happens as scheduled.
func Run(ctx context.Context, name string, initialDelay, interval time.Duration, fn func(context.Context) error, log *slog.Logger) {
	timer := time.NewTimer(initialDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if err := fn(ctx); err != nil && ctx.Err() == nil {
			log.Warn(name+" failed; will retry next interval", "error", err)
		}
		timer.Reset(interval)
	}
}
```

- [ ] **Step 3: Add the sweeper and purger to `Outbox.Run`**

In `outbox/outbox.go`:
- Add `"sync"` and `".../libs/go/messaging/internal/periodic"` to the imports.
- Replace `Run` with the code below, and add the two methods under it:

```go
const purgeBatch = 1000

// Run publishes committed events, sweeps rows left unsent and purges old sent rows, until ctx is done.
func (o *Outbox) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() { o.dispatcher.Run(ctx) })
	wg.Go(func() { periodic.Run(ctx, "outbox-sweeper", o.cfg.SweepInterval, o.cfg.SweepInterval, o.sweep, o.log) })
	wg.Go(func() { periodic.Run(ctx, "outbox-purger", o.cfg.PurgeInitialDelay, o.cfg.PurgeInterval, o.purge, o.log) })
	wg.Wait()
}

// sweep drains: it keeps sweeping while full batches come back (ADR-0081).
func (o *Outbox) sweep(ctx context.Context) error {
	for {
		n, err := o.relay.Sweep(ctx, o.cfg.GracePeriod, o.cfg.BatchSize)
		if err != nil || n < o.cfg.BatchSize {
			return err
		}
	}
}

// purge deletes sent rows older than the retention period, in batches (ADR-0084).
func (o *Outbox) purge(ctx context.Context) error {
	for {
		n, err := purgeSentBefore(ctx, o.pool, o.now().Add(-o.cfg.Retention), purgeBatch)
		if err != nil || n < purgeBatch {
			return err
		}
	}
}
```

- [ ] **Step 4: Run the tests**

Run: `go vet ./... && go test -count=1 ./internal/periodic/ ./outbox/`. Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): outbox sweeper and retention purge"
```

---

### Task 8: Inbox and its purge

**Files:**
- Create: `libs/go/messaging/inbox/inbox.go`
- Create: `libs/go/messaging/inbox/inbox_test.go`

**Interfaces:**
- Consumes: `periodic.Run`, `schema.Migrate`, `testkit`.
- Produces:
  - `inbox.FirstDelivery(ctx context.Context, tx pgx.Tx, group string, eventID uuid.UUID) (bool, error)`
  - `type Config struct{ PurgeInterval, PurgeInitialDelay, Retention time.Duration }`
  - `DefaultConfig() Config`
  - `Purge(ctx context.Context, pool *pgxpool.Pool, before time.Time) (int64, error)`
  - `RunPurger(ctx context.Context, pool *pgxpool.Pool, cfg Config, log *slog.Logger)`

- [ ] **Step 1: Write the failing tests**

`inbox/inbox_test.go`:

```go
package inbox

import (
	"context"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) { testkit.Main(m) }

var ctx = context.Background()

func newDB(t *testing.T) *pgxpool.Pool {
	pool := testkit.NewDatabase(t)
	require.NoError(t, schema.Migrate(ctx, pool))
	return pool
}

func first(t *testing.T, pool *pgxpool.Pool, group string, id uuid.UUID) bool {
	var ok bool
	require.NoError(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		ok, err = FirstDelivery(ctx, tx, group, id)
		return err
	}))
	return ok
}

func TestOnlyTheFirstDeliveryPerGroupRuns(t *testing.T) {
	pool := newDB(t)
	id := uuid.New()

	require.True(t, first(t, pool, "billing", id))
	require.False(t, first(t, pool, "billing", id))
	require.True(t, first(t, pool, "search", id), "groups are independent")
}

func TestARolledBackEffectCanRunAgain(t *testing.T) {
	pool := newDB(t)
	id := uuid.New()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	ok, err := FirstDelivery(ctx, tx, "billing", id)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, tx.Rollback(ctx))

	require.True(t, first(t, pool, "billing", id))
}

func TestPurgeDeletesOnlyOldEntries(t *testing.T) {
	pool := newDB(t)
	old, recent := uuid.New(), uuid.New()
	first(t, pool, "billing", old)
	first(t, pool, "billing", recent)
	_, err := pool.Exec(ctx, "update processed_events set processed_at = now() - interval '40 days' where event_id = $1", old)
	require.NoError(t, err)

	n, err := Purge(ctx, pool, time.Now().Add(-DefaultConfig().Retention))
	require.NoError(t, err)

	require.EqualValues(t, 1, n)
	require.True(t, first(t, pool, "billing", old), "a purged entry no longer deduplicates")
	require.False(t, first(t, pool, "billing", recent))
}
```

Run: `go test ./inbox/`. Expected: FAIL (`undefined: FirstDelivery`).

- [ ] **Step 2: Implement the inbox**

`inbox/inbox.go`:

```go
// Package inbox deduplicates database side effects per consumer group (ADR-0035, ADR-0085).
package inbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/periodic"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Config holds the purge settings. Retention must exceed DLT retention (30 days), so a replayed record
// is still recognised (ADR-0085, ADR-0086).
type Config struct {
	PurgeInterval     time.Duration
	PurgeInitialDelay time.Duration
	Retention         time.Duration
}

// DefaultConfig returns the ADR-0086 and ADR-0088 values.
func DefaultConfig() Config {
	return Config{PurgeInterval: 24 * time.Hour, PurgeInitialDelay: time.Minute, Retention: 35 * 24 * time.Hour}
}

// FirstDelivery records the event for group in tx and reports whether this is its first delivery.
// Run the effect only when it returns true, in the same transaction, so both commit or neither does.
func FirstDelivery(ctx context.Context, tx pgx.Tx, group string, eventID uuid.UUID) (bool, error) {
	tag, err := tx.Exec(ctx,
		`insert into processed_events (consumer_group, event_id) values ($1, $2) on conflict do nothing`,
		group, eventID)
	return tag.RowsAffected() == 1, err
}

const purgeBatch = 1000

// Purge deletes entries processed before the cutoff, in batches, and returns how many it deleted.
func Purge(ctx context.Context, pool *pgxpool.Pool, before time.Time) (int64, error) {
	var total int64
	for {
		tag, err := pool.Exec(ctx, `delete from processed_events where (consumer_group, event_id) in (
			select consumer_group, event_id from processed_events where processed_at < $1 limit $2)`,
			before, purgeBatch)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < purgeBatch {
			return total, nil
		}
	}
}

// RunPurger purges entries older than the retention period on cfg's schedule, until ctx is done.
func RunPurger(ctx context.Context, pool *pgxpool.Pool, cfg Config, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	periodic.Run(ctx, "inbox-purger", cfg.PurgeInitialDelay, cfg.PurgeInterval, func(ctx context.Context) error {
		_, err := Purge(ctx, pool, time.Now().Add(-cfg.Retention))
		return err
	}, log)
}
```

- [ ] **Step 3: Run the tests**

Run: `go vet ./... && go test -count=1 ./inbox/`. Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): inbox deduplication with retention purge"
```

---
### Task 9: Circuit breaker with the project defaults

**Files:**
- Create: `libs/go/messaging/breaker/breaker.go`
- Create: `libs/go/messaging/breaker/breaker_test.go`

**Interfaces:**
- Produces:
  - `type Config struct{ FailureThreshold, FailureCapacity uint; SlowCall, OpenDelay time.Duration; HalfOpenSuccesses, HalfOpenCalls uint }`
  - `DefaultConfig() Config`
  - `var ErrOpen = circuitbreaker.ErrOpen`
  - `New(name string, cfg Config, log *slog.Logger) *Breaker`
  - `(*Breaker).Run(ctx context.Context, fn func(context.Context) error) error`
  - `(*Breaker).State() circuitbreaker.State`
  - `(*Breaker).OpenDelay() time.Duration`
  - `(*Breaker).OnStateChange(fn func(circuitbreaker.State))`
  - States come from `github.com/failsafe-go/failsafe-go/circuitbreaker` (`OpenState`, `HalfOpenState`, `ClosedState`).

failsafe-go maps onto the Resilience4j defaults in the Java library (ADR-0086) as follows:

| Resilience4j default | failsafe-go equivalent |
|---|---|
| 50 % of a 20-call window, at least 10 calls | 10 failures within the last 20 executions |
| A slow call (> 5 s) counts as a failure | `Run` reports a slow success to the breaker as a failure, but still returns success to the caller |
| 30 s open | `WithDelay(30 s)` |
| 3 half-open calls, closing below 50 % failures | 2 successes out of 3 |

failsafe-go moves from open to half-open lazily, on the next call after the delay. Task 12 therefore resumes fetching when the delay elapses, rather than waiting for a state change.

- [ ] **Step 1: Write the failing tests**

`breaker/breaker_test.go`:

```go
package breaker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/stretchr/testify/require"
)

var (
	ctx  = context.Background()
	fail = func(context.Context) error { return errors.New("down") }
	ok   = func(context.Context) error { return nil }
)

func TestOpensAfterTenFailuresAndClosesAfterTrialSuccesses(t *testing.T) {
	cfg := DefaultConfig()
	cfg.OpenDelay = 200 * time.Millisecond
	b := New("dependency", cfg, nil)
	var mu sync.Mutex
	var states []circuitbreaker.State
	b.OnStateChange(func(s circuitbreaker.State) { mu.Lock(); states = append(states, s); mu.Unlock() })

	for range 9 {
		require.Error(t, b.Run(ctx, fail))
	}
	require.Equal(t, circuitbreaker.ClosedState, b.State(), "fewer than 10 failures keep it closed")
	require.Error(t, b.Run(ctx, fail))
	require.Equal(t, circuitbreaker.OpenState, b.State())

	called := false
	require.ErrorIs(t, b.Run(ctx, func(context.Context) error { called = true; return nil }), ErrOpen)
	require.False(t, called, "an open breaker does not call the dependency")

	time.Sleep(250 * time.Millisecond)
	for range 3 {
		require.NoError(t, b.Run(ctx, ok))
	}
	require.Equal(t, circuitbreaker.ClosedState, b.State())
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(states) == 3
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, []circuitbreaker.State{circuitbreaker.OpenState, circuitbreaker.HalfOpenState, circuitbreaker.ClosedState}, states)
}

func TestSlowSuccessesCountAsFailuresButStillSucceed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FailureThreshold, cfg.FailureCapacity = 2, 2
	cfg.SlowCall = 20 * time.Millisecond
	b := New("dependency", cfg, nil)
	slow := func(context.Context) error { time.Sleep(40 * time.Millisecond); return nil }

	require.NoError(t, b.Run(ctx, slow))
	require.NoError(t, b.Run(ctx, slow))

	require.Equal(t, circuitbreaker.OpenState, b.State())
}

func TestDefaults(t *testing.T) {
	require.Equal(t, Config{FailureThreshold: 10, FailureCapacity: 20, SlowCall: 5 * time.Second,
		OpenDelay: 30 * time.Second, HalfOpenSuccesses: 2, HalfOpenCalls: 3}, DefaultConfig())
	require.Equal(t, 30*time.Second, New("d", DefaultConfig(), nil).OpenDelay())
}
```

Run: `go test ./breaker/`. Expected: FAIL (`undefined: New`).

- [ ] **Step 2: Implement the breaker**

`breaker/breaker.go`:

```go
// Package breaker wraps a failsafe-go circuit breaker with the project defaults (ADR-0038, ADR-0086).
// Consumers pause their partitions while a breaker is open (consumer.PauseWhileOpen, ADR-0036).
package breaker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
)

// ErrOpen is returned by Run, without calling the function, while the breaker is open.
var ErrOpen = circuitbreaker.ErrOpen

// Config holds the breaker thresholds.
type Config struct {
	FailureThreshold  uint          // failures that open the breaker…
	FailureCapacity   uint          // …within this many most recent calls
	SlowCall          time.Duration // successes slower than this count as failures
	OpenDelay         time.Duration // time open before a trial call is allowed
	HalfOpenSuccesses uint          // trial successes that close the breaker…
	HalfOpenCalls     uint          // …within this many trial calls
}

// DefaultConfig returns the failsafe-go equivalent of the ADR-0086 defaults.
func DefaultConfig() Config {
	return Config{FailureThreshold: 10, FailureCapacity: 20, SlowCall: 5 * time.Second,
		OpenDelay: 30 * time.Second, HalfOpenSuccesses: 2, HalfOpenCalls: 3}
}

// errSlowCall reports a slow success to the breaker as a failure.
var errSlowCall = errors.New("slow call")

// Breaker guards calls to one dependency.
type Breaker struct {
	name string
	cfg  Config
	cb   circuitbreaker.CircuitBreaker[any]

	mu        sync.Mutex
	listeners []func(circuitbreaker.State)
}

func New(name string, cfg Config, log *slog.Logger) *Breaker {
	if log == nil {
		log = slog.Default()
	}
	b := &Breaker{name: name, cfg: cfg}
	b.cb = circuitbreaker.NewBuilder[any]().
		WithFailureThresholdRatio(cfg.FailureThreshold, cfg.FailureCapacity).
		WithSuccessThresholdRatio(cfg.HalfOpenSuccesses, cfg.HalfOpenCalls).
		WithDelay(cfg.OpenDelay).
		OnStateChanged(func(e circuitbreaker.StateChangedEvent) {
			log.Info("circuit breaker state changed", "breaker", name, "from", e.OldState, "to", e.NewState)
			b.notify(e.NewState)
		}).
		Build()
	return b
}

// Run calls fn through the breaker. While the breaker is open it returns ErrOpen without calling fn.
func (b *Breaker) Run(ctx context.Context, fn func(context.Context) error) error {
	err := failsafe.With(b.cb).WithContext(ctx).Run(func() error {
		start := time.Now()
		err := fn(ctx)
		if err == nil && time.Since(start) > b.cfg.SlowCall {
			return errSlowCall
		}
		return err
	})
	if errors.Is(err, errSlowCall) {
		return nil
	}
	return err
}

func (b *Breaker) State() circuitbreaker.State { return b.cb.State() }

func (b *Breaker) OpenDelay() time.Duration { return b.cfg.OpenDelay }

// OnStateChange registers fn to be called with the new state after every transition.
func (b *Breaker) OnStateChange(fn func(circuitbreaker.State)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listeners = append(b.listeners, fn)
}

func (b *Breaker) notify(s circuitbreaker.State) {
	b.mu.Lock()
	listeners := append([]func(circuitbreaker.State){}, b.listeners...)
	b.mu.Unlock()
	for _, fn := range listeners {
		fn(s)
	}
}
```

- [ ] **Step 3: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./breaker/`

Expected: PASS. If failsafe-go's ratio thresholding behaves differently from the comments, for example opening before 10 failures, change the test only if the new behaviour still meets ADR-0086's intent, and report it.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): circuit breaker with the project defaults"
```

---

### Task 10: Classified retries and dead-lettering

**Files:**
- Create: `libs/go/messaging/consumer/process.go`
- Create: `libs/go/messaging/consumer/process_test.go`

**Interfaces:**
- Consumes:
  - from `event`: `IsPermanent`, `Cause`, and the `HeaderDLT*` constants;
  - `topics.DLT` and `topics.Original`;
  - `breaker.ErrOpen`;
  - `tracing.Extract`.
- Produces:
  - `type Handler func(ctx context.Context, r *kgo.Record) error`
  - `type RetryConfig struct{ InitialInterval time.Duration; Multiplier float64; MaxInterval, Jitter time.Duration; MaxAttempts int; OpenBreakerInterval time.Duration }`
  - `DefaultRetryConfig() RetryConfig`
  - unexported, for Task 11: `processor` (fields `group, handler, retry, publish, sleep, now, log`), `(*processor).process(ctx, r) bool`, and `sleepCtx`.

- [ ] **Step 1: Write the failing tests**

`consumer/process_test.go`:

```go
package consumer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type fakeDLT struct {
	mu        sync.Mutex
	records   []*kgo.Record
	failFirst int
}

func (f *fakeDLT) publish(_ context.Context, r *kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failFirst > 0 {
		f.failFirst--
		return errors.New("broker down")
	}
	f.records = append(f.records, r)
	return nil
}

// scripted returns a handler that returns errs in order, then nil, and counts its calls.
func scripted(errs ...error) (Handler, *int) {
	calls := 0
	return func(context.Context, *kgo.Record) error {
		calls++
		if calls <= len(errs) {
			return errs[calls-1]
		}
		return nil
	}, &calls
}

func newProcessor(h Handler, dlt *fakeDLT) (*processor, *[]time.Duration) {
	var slept []time.Duration
	p := &processor{
		group: "g1", handler: h, retry: DefaultRetryConfig(), publish: dlt.publish,
		sleep: func(ctx context.Context, d time.Duration) bool { slept = append(slept, d); return ctx.Err() == nil },
		now:   func() time.Time { return time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC) },
		log:   slog.Default(),
	}
	return p, &slept
}

func record() *kgo.Record {
	return &kgo.Record{Topic: "orders.v1", Partition: 2, Offset: 41, Key: []byte("order-1"), Value: []byte{1},
		Headers: []kgo.RecordHeader{{Key: event.HeaderEventID, Value: []byte("e1")}}}
}

func header(r *kgo.Record, name string) string { v, _ := event.Header(r, name); return v }

var ctx = context.Background()

func TestSuccessNeedsNoRetry(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted()
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, 1, *calls)
	require.Empty(t, *slept)
	require.Empty(t, dlt.records)
}

func TestTransientFailuresAreRetriedWithBackoff(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted(errors.New("blip"), errors.New("blip"))
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, 3, *calls)
	require.Len(t, *slept, 2)
	require.InDelta(t, 500*time.Millisecond, (*slept)[0], float64(100*time.Millisecond))
	require.InDelta(t, time.Second, (*slept)[1], float64(200*time.Millisecond))
	require.Empty(t, dlt.records)
}

func TestExhaustedRetriesGoToTheGroupDLTWithMetadata(t *testing.T) {
	dlt := &fakeDLT{}
	fail := errors.New("db timeout")
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return fail }, dlt)

	require.True(t, p.process(ctx, record()))

	require.Len(t, dlt.records, 1)
	d := dlt.records[0]
	require.Equal(t, "orders.v1.g1.dlt", d.Topic)
	require.Equal(t, []byte("order-1"), d.Key)
	require.Equal(t, []byte{1}, d.Value)
	require.Equal(t, "e1", header(d, event.HeaderEventID), "original headers are kept")
	require.Equal(t, "orders.v1", header(d, event.HeaderDLTOriginalTopic))
	require.Equal(t, "2", header(d, event.HeaderDLTOriginalPartition))
	require.Equal(t, "41", header(d, event.HeaderDLTOriginalOffset))
	require.Equal(t, "g1", header(d, event.HeaderDLTConsumerGroup))
	require.Equal(t, "*errors.errorString", header(d, event.HeaderDLTErrorClass))
	require.Equal(t, "db timeout", header(d, event.HeaderDLTErrorMessage))
	require.Equal(t, "5", header(d, event.HeaderDLTAttempts))
	require.Equal(t, "2026-10-23T09:00:00Z", header(d, event.HeaderDLTFailedAt))
}

func TestPermanentFailuresSkipRetries(t *testing.T) {
	dlt := &fakeDLT{}
	h, calls := scripted(event.Permanent(errors.New("bad payload")))
	p, slept := newProcessor(h, dlt)

	require.True(t, p.process(ctx, record()))

	require.Equal(t, 1, *calls)
	require.Empty(t, *slept)
	require.Len(t, dlt.records, 1)
	require.Equal(t, "1", header(dlt.records[0], event.HeaderDLTAttempts))
	require.Equal(t, "*errors.errorString", header(dlt.records[0], event.HeaderDLTErrorClass))
	require.Equal(t, "bad payload", header(dlt.records[0], event.HeaderDLTErrorMessage))
}

func TestProtobufParseErrorsArePermanent(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error {
		return proto.Unmarshal([]byte{0xff}, &wrapperspb.StringValue{})
	}, dlt)

	require.True(t, p.process(ctx, record()))
	require.Equal(t, "1", header(dlt.records[0], event.HeaderDLTAttempts))
}

func TestFailuresFromTheRedriveTopicGoToTheOriginalDLT(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return event.Permanent(errors.New("bad")) }, dlt)
	r := record()
	r.Topic = "orders.v1.g1.redrive"
	r.Headers = append(r.Headers,
		kgo.RecordHeader{Key: event.HeaderDLTAttempts, Value: []byte("5")},
		kgo.RecordHeader{Key: event.HeaderDLTErrorMessage, Value: []byte("old")})

	require.True(t, p.process(ctx, r))

	d := dlt.records[0]
	require.Equal(t, "orders.v1.g1.dlt", d.Topic)
	require.Equal(t, "orders.v1.g1.redrive", header(d, event.HeaderDLTOriginalTopic))
	attempts := 0
	for _, h := range d.Headers {
		if h.Key == event.HeaderDLTAttempts {
			attempts++
		}
	}
	require.Equal(t, 1, attempts, "earlier dlt-* headers are replaced")
	require.Equal(t, "bad", header(d, event.HeaderDLTErrorMessage))
}

func TestAnOpenBreakerIsWaitedOutAndRestartsTheCount(t *testing.T) {
	dlt := &fakeDLT{}
	blip := errors.New("blip")
	h, calls := scripted(blip, blip, breaker.ErrOpen, blip, blip)
	p, slept := newProcessor(h, dlt)
	p.retry.MaxAttempts = 3

	require.True(t, p.process(ctx, record()))

	require.Equal(t, 6, *calls)
	require.Empty(t, dlt.records, "without the restart, the 4th call would have dead-lettered")
	require.Equal(t, time.Second, (*slept)[2])
}

func TestStopsWithoutDeadLetteringWhenTheContextEnds(t *testing.T) {
	dlt := &fakeDLT{}
	runCtx, cancel := context.WithCancel(ctx)
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { cancel(); return errors.New("interrupted") }, dlt)

	require.False(t, p.process(runCtx, record()))
	require.Empty(t, dlt.records)
}

func TestDLTPublishingIsRetried(t *testing.T) {
	dlt := &fakeDLT{failFirst: 2}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error { return event.Permanent(errors.New("bad")) }, dlt)

	require.True(t, p.process(ctx, record()))
	require.Len(t, dlt.records, 1)
}

func TestAPanicIsATransientFailure(t *testing.T) {
	dlt := &fakeDLT{}
	calls := 0
	p, slept := newProcessor(func(context.Context, *kgo.Record) error {
		calls++
		if calls == 1 {
			panic("nil map")
		}
		return nil
	}, dlt)

	require.True(t, p.process(ctx, record()))
	require.Len(t, *slept, 1)
}

func TestLongErrorMessagesAreTruncated(t *testing.T) {
	dlt := &fakeDLT{}
	p, _ := newProcessor(func(context.Context, *kgo.Record) error {
		return event.Permanent(errors.New(strings.Repeat("é", 3000))) // 6,000 bytes
	}, dlt)

	require.True(t, p.process(ctx, record()))
	msg := header(dlt.records[0], event.HeaderDLTErrorMessage)
	require.LessOrEqual(t, len(msg), 4000)
	require.True(t, strings.HasPrefix(strings.Repeat("é", 3000), msg))
}

func TestBackoff(t *testing.T) {
	p, _ := newProcessor(nil, &fakeDLT{})
	p.retry.Jitter = 0
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second}
	for i, w := range want {
		require.Equal(t, w, p.backoff(i+1), "attempt %d", i+1)
	}

	p.retry.Jitter = 100 * time.Millisecond // ±20 %
	for range 100 {
		require.InDelta(t, 500*time.Millisecond, p.backoff(1), float64(100*time.Millisecond))
		require.InDelta(t, 4*time.Second, p.backoff(4), float64(800*time.Millisecond))
		require.LessOrEqual(t, p.backoff(6), 10*time.Second)
	}
}
```

Run: `go test ./consumer/`. Expected: FAIL (`undefined: processor`).

- [ ] **Step 2: Implement the processor**

`consumer/process.go`:

```go
// Package consumer runs franz-go group consumers with the project's error handling: classified retries,
// per-group dead-letter topics, redrive topics and pausing on open circuit breakers (ADR-0036,
// ADR-0055, ADR-0056, ADR-0089, ADR-0090, ADR-0093).
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/tracing"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Handler processes one record. Return:
//   - nil when the record is handled;
//   - an error marked with event.Permanent (or a Protobuf parse error) when retrying cannot help;
//   - breaker.ErrOpen (from breaker.Run) to wait out a failing dependency;
//   - any other error to retry.
//
// ctx carries the record's trace context and is cancelled when the partition is revoked or the
// consumer stops.
type Handler func(ctx context.Context, r *kgo.Record) error

// RetryConfig holds the consumer's retry settings (ADR-0086).
type RetryConfig struct {
	InitialInterval     time.Duration
	Multiplier          float64
	MaxInterval         time.Duration
	Jitter              time.Duration // at the initial interval; scales with the delay (±20 % by default)
	MaxAttempts         int           // deliveries in total, including the first
	OpenBreakerInterval time.Duration // retry interval while a breaker is open
}

// DefaultRetryConfig returns the ADR-0086 values.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{InitialInterval: 500 * time.Millisecond, Multiplier: 2, MaxInterval: 10 * time.Second,
		Jitter: 100 * time.Millisecond, MaxAttempts: 5, OpenBreakerInterval: time.Second}
}

const maxErrorMessageBytes = 4000

// processor applies the error handling to one record at a time.
type processor struct {
	group   string
	handler Handler
	retry   RetryConfig
	publish func(context.Context, *kgo.Record) error // dead-letter publishing
	sleep   func(context.Context, time.Duration) bool
	now     func() time.Time
	log     *slog.Logger
}

// process handles r until it succeeds or is dead-lettered, and then returns true: the record can be
// marked for commit. It returns false when ctx ends first, and the record must not be marked.
func (p *processor) process(ctx context.Context, r *kgo.Record) bool {
	attempt := 1
	for {
		err := p.call(ctx, r)
		switch {
		case err == nil:
			return true
		case ctx.Err() != nil:
			return false
		case errors.Is(err, breaker.ErrOpen):
			// The partitions are paused (PauseWhileOpen). Like Spring when the exception type
			// changes, restart the count, so an outage never dead-letters a record.
			attempt = 1
			if !p.sleep(ctx, p.retry.OpenBreakerInterval) {
				return false
			}
		case event.IsPermanent(err) || attempt >= p.retry.MaxAttempts:
			return p.deadLetter(ctx, r, err, attempt)
		default:
			p.log.Debug("record failed; retrying", "topic", r.Topic, "partition", r.Partition,
				"offset", r.Offset, "attempt", attempt, "error", err)
			if !p.sleep(ctx, p.backoff(attempt)) {
				return false
			}
			attempt++
		}
	}
}

func (p *processor) call(ctx context.Context, r *kgo.Record) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("handler panicked: %v", v)
		}
	}()
	return p.handler(tracing.Extract(ctx, r), r)
}

// backoff returns the delay after the given attempt: the initial interval times the multiplier to the
// power attempt-1, randomised by the jitter (scaled with the delay), and capped at the maximum.
func (p *processor) backoff(attempt int) time.Duration {
	d := float64(p.retry.InitialInterval) * math.Pow(p.retry.Multiplier, float64(attempt-1))
	if p.retry.Jitter > 0 && p.retry.InitialInterval > 0 {
		spread := d * float64(p.retry.Jitter) / float64(p.retry.InitialInterval)
		d += (rand.Float64()*2 - 1) * spread
	}
	return time.Duration(min(d, float64(p.retry.MaxInterval)))
}

// deadLetter publishes r to the group's DLT, retrying until it succeeds or ctx ends.
func (p *processor) deadLetter(ctx context.Context, r *kgo.Record, cause error, attempts int) bool {
	dlt := p.deadLetterRecord(r, cause, attempts)
	for retry := 1; ; retry++ {
		err := p.publish(ctx, dlt)
		if err == nil {
			p.log.Warn("record dead-lettered", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset,
				"dlt", dlt.Topic, "attempts", attempts, "error", cause)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		p.log.Error("publishing to the DLT failed; retrying", "dlt", dlt.Topic, "error", err)
		if !p.sleep(ctx, p.backoff(min(retry, p.retry.MaxAttempts))) {
			return false
		}
	}
}

// deadLetterRecord copies r for the DLT, keeping its key, value and headers and replacing any dlt-*
// headers with this failure's (ADR-0093).
func (p *processor) deadLetterRecord(r *kgo.Record, cause error, attempts int) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(r.Headers)+8)
	for _, h := range r.Headers {
		if !strings.HasPrefix(h.Key, event.HeaderDLTPrefix) {
			headers = append(headers, h)
		}
	}
	msg := cause.Error()
	if len(msg) > maxErrorMessageBytes {
		msg = strings.ToValidUTF8(msg[:maxErrorMessageBytes], "")
	}
	add := func(key, value string) { headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)}) }
	add(event.HeaderDLTOriginalTopic, r.Topic)
	add(event.HeaderDLTOriginalPartition, strconv.Itoa(int(r.Partition)))
	add(event.HeaderDLTOriginalOffset, strconv.FormatInt(r.Offset, 10))
	add(event.HeaderDLTConsumerGroup, p.group)
	add(event.HeaderDLTErrorClass, fmt.Sprintf("%T", event.Cause(cause)))
	add(event.HeaderDLTErrorMessage, msg)
	add(event.HeaderDLTAttempts, strconv.Itoa(attempts))
	add(event.HeaderDLTFailedAt, p.now().UTC().Format(time.RFC3339Nano))
	return &kgo.Record{
		Topic:   topics.DLT(topics.Original(r.Topic, p.group), p.group),
		Key:     r.Key,
		Value:   r.Value,
		Headers: headers,
	}
}

// sleepCtx waits for d and reports false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
```

- [ ] **Step 3: Run the tests**

Run: `go mod tidy && go vet ./... && go test -count=1 ./consumer/`. Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): classified retries and per-group dead-letter topics"
```

---

### Task 11: The group consumer with a goroutine per partition

**Files:**
- Create: `libs/go/messaging/consumer/consumer.go`
- Create: `libs/go/messaging/consumer/consumer_test.go`

**Interfaces:**
- Consumes:
  - `processor` and `sleepCtx` from Task 10;
  - `producer.Options` and `producer.DefaultConfig`;
  - `topics.Redrive`;
  - `testkit`.
- Produces:
  - `type Config struct{ Group string; Topics []string; Retry RetryConfig; Producer producer.Config; MaxPollRecords int; ClientOptions []kgo.Opt }`
  - `DefaultConfig(group string, topics ...string) Config`
  - `New(cfg Config, handler Handler, log *slog.Logger) (*Consumer, error)`
  - `(*Consumer).Run(ctx context.Context)`
  - for Task 12: the unexported fields `client`, `topics`, `pauseMu`, `openBreakers` and `breakerGen`.

How it works:
- Polling stays on one goroutine. Each partition's records go to that partition's worker queue without blocking. A partition whose queue reaches 4 batches is paused with `PauseFetchPartitions` until its worker catches up. franz-go drops buffered data for paused partitions and fetches it again later.
- Workers mark each record once it has been handled or dead-lettered. `AutoCommitMarks` commits the marks periodically.
- With `BlockRebalanceOnPoll`, the revoke callback runs only after `AllowRebalance`. It stops the revoked partitions' workers, which cancels any retry wait, waits for them, and commits synchronously.

- [ ] **Step 1: Write the failing integration tests**

`consumer/consumer_test.go`:

```go
package consumer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func fastRetry() RetryConfig {
	r := DefaultRetryConfig()
	r.InitialInterval, r.MaxInterval, r.Jitter = 10*time.Millisecond, 50*time.Millisecond, 0
	r.MaxAttempts = 3
	r.OpenBreakerInterval = 50 * time.Millisecond
	return r
}

// setup creates a topic with its redrive and DLT topics for a new group.
func setup(t *testing.T) (topic, group string) {
	topic = testkit.Topic(t, "orders")
	group = "g" + uuid.NewString()[:8]
	testkit.CreateTopics(t, topics.Redrive(topic, group), topics.DLT(topic, group))
	return topic, group
}

// run starts a consumer and returns it with an idempotent stop function, also called at cleanup.
func run(t *testing.T, cfg Config, h Handler) (*Consumer, func()) {
	t.Helper()
	cfg.ClientOptions = append(cfg.ClientOptions, kgo.SeedBrokers(testkit.Brokers(t)))
	c, err := New(cfg, h, nil)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(runCtx); close(done) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return c, stop
}

// produce sends key/value pairs in order.
func produce(t *testing.T, topic string, keyValues ...string) {
	t.Helper()
	cl := testkit.Client(t, producer.Options(producer.DefaultConfig())...)
	for i := 0; i < len(keyValues); i += 2 {
		r := &kgo.Record{Topic: topic, Key: []byte(keyValues[i]), Value: []byte(keyValues[i+1])}
		require.NoError(t, cl.ProduceSync(context.Background(), r).FirstErr())
	}
}

type collector struct {
	mu     sync.Mutex
	values []string
}

func (c *collector) add(v string) { c.mu.Lock(); c.values = append(c.values, v); c.mu.Unlock() }

func (c *collector) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.values)
}

func (c *collector) distinct() int {
	s := c.snapshot()
	slices.Sort(s)
	return len(slices.Compact(s))
}

func collect(c *collector) Handler {
	return func(_ context.Context, r *kgo.Record) error { c.add(string(r.Value)); return nil }
}

func TestARestartedConsumerResumesFromCommittedOffsets(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	produce(t, topic, "a", "1", "b", "2", "c", "3")
	var first collector
	_, stop := run(t, cfg, collect(&first))
	require.Eventually(t, func() bool { return len(first.snapshot()) == 3 }, 60*time.Second, 50*time.Millisecond)
	stop()

	var second collector
	run(t, cfg, collect(&second))
	produce(t, topic, "d", "4")

	require.Eventually(t, func() bool { return slices.Contains(second.snapshot(), "4") }, 60*time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"4"}, second.snapshot())
}

func TestRecordsWithTheSameKeyStayInOrder(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	var want []string
	var kv []string
	for i := range 20 {
		want = append(want, fmt.Sprint(i))
		kv = append(kv, "same", fmt.Sprint(i))
	}
	produce(t, topic, kv...)
	var got collector

	run(t, cfg, collect(&got))

	require.Eventually(t, func() bool { return len(got.snapshot()) == 20 }, 60*time.Second, 50*time.Millisecond)
	require.Equal(t, want, got.snapshot())
}

func TestAFailingRecordIsDeadLetteredAndTheNextOneProcessed(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	var got collector
	run(t, cfg, func(_ context.Context, r *kgo.Record) error {
		if string(r.Value) == "bad" {
			return errors.New("db timeout")
		}
		got.add(string(r.Value))
		return nil
	})

	produce(t, topic, "k", "bad", "k", "good")

	require.Eventually(t, func() bool { return slices.Contains(got.snapshot(), "good") }, 60*time.Second, 50*time.Millisecond)
	dlt := testkit.ReadAll(t, topics.DLT(topic, group), 1, 30*time.Second)
	require.Len(t, dlt, 1)
	attempts, _ := event.Header(dlt[0], event.HeaderDLTAttempts)
	original, _ := event.Header(dlt[0], event.HeaderDLTOriginalTopic)
	require.Equal(t, "3", attempts)
	require.Equal(t, topic, original)
	require.Equal(t, []byte("bad"), dlt[0].Value)
}

func TestTheRedriveTopicIsConsumed(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	var from collector
	run(t, cfg, func(_ context.Context, r *kgo.Record) error { from.add(r.Topic); return nil })

	produce(t, topics.Redrive(topic, group), "k", "again")

	require.Eventually(t, func() bool { return slices.Contains(from.snapshot(), topics.Redrive(topic, group)) },
		60*time.Second, 50*time.Millisecond)
}

func TestASlowPartitionDoesNotHoldUpTheOthers(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	partition := func(key string) int {
		return kgo.StickyKeyPartitioner(nil).ForTopic(topic).Partition(&kgo.Record{Key: []byte(key)}, 3)
	}
	slow, fast := "k0", ""
	for i := 1; fast == ""; i++ {
		if k := fmt.Sprintf("k%d", i); partition(k) != partition(slow) {
			fast = k
		}
	}
	release := make(chan struct{})
	defer close(release)
	var got collector
	run(t, cfg, func(ctx context.Context, r *kgo.Record) error {
		if string(r.Key) == slow {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		got.add(string(r.Value))
		return nil
	})

	produce(t, topic, slow, "blocked", fast, "free")

	require.Eventually(t, func() bool { return slices.Contains(got.snapshot(), "free") }, 60*time.Second, 50*time.Millisecond)
	require.NotContains(t, got.snapshot(), "blocked")
}

func TestPartitionsMoveToTheRemainingMember(t *testing.T) {
	topic, group := setup(t)
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	var got collector
	produceN := func(prefix string) {
		var kv []string
		for i := range 30 {
			kv = append(kv, fmt.Sprintf("%s%d", prefix, i), fmt.Sprintf("%s%d", prefix, i))
		}
		produce(t, topic, kv...)
	}
	_, stopFirst := run(t, cfg, collect(&got))
	produceN("a")
	require.Eventually(t, func() bool { return got.distinct() == 30 }, 60*time.Second, 50*time.Millisecond)

	run(t, cfg, collect(&got))
	stopFirst()
	produceN("b")

	require.Eventually(t, func() bool { return got.distinct() == 60 }, 90*time.Second, 50*time.Millisecond)
}

func TestNewValidatesTheConfig(t *testing.T) {
	_, err := New(DefaultConfig("", "orders"), nil, nil)
	require.ErrorContains(t, err, "Group")
	_, err = New(DefaultConfig("g"), nil, nil)
	require.ErrorContains(t, err, "topic")
	cfg := DefaultConfig("g", "orders")
	cfg.Retry.MaxAttempts = 0
	_, err = New(cfg, nil, nil)
	require.ErrorContains(t, err, "MaxAttempts")
}
```

Run: `go test ./consumer/`. Expected: FAIL (`undefined: New`).

- [ ] **Step 2: Implement the consumer**

`consumer/consumer.go`:

```go
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config configures a group consumer.
type Config struct {
	Group          string
	Topics         []string        // the consumer also reads each topic's redrive topic (ADR-0056)
	Retry          RetryConfig
	Producer       producer.Config // for dead-letter publishing (ADR-0083)
	MaxPollRecords int
	ClientOptions  []kgo.Opt       // seed brokers, TLS, SASL, client ID…
}

// DefaultConfig returns a Config with the ADR-0086 retry and producer settings.
func DefaultConfig(group string, topics ...string) Config {
	return Config{Group: group, Topics: topics, Retry: DefaultRetryConfig(), Producer: producer.DefaultConfig(),
		MaxPollRecords: 500}
}

// A partition whose worker has this many polled batches waiting is paused until the worker catches up.
const pauseAtQueuedBatches = 4

// Consumer is a franz-go group consumer that processes each assigned partition on its own goroutine
// (ADR-0089) and commits records once handled or dead-lettered (ADR-0090).
type Consumer struct {
	cfg    Config
	topics []string // the configured topics and their redrive topics
	client *kgo.Client
	proc   *processor
	log    *slog.Logger

	mu      sync.Mutex
	workers map[topicPartition]*worker

	pauseMu      sync.Mutex
	openBreakers map[*breaker.Breaker]uint64
	breakerGen   uint64
}

type topicPartition struct {
	topic     string
	partition int32
}

func (tp topicPartition) asMap() map[string][]int32 { return map[string][]int32{tp.topic: {tp.partition}} }

// New builds a consumer. Call Run once; it closes the client when it returns.
func New(cfg Config, handler Handler, log *slog.Logger) (*Consumer, error) {
	if cfg.Group == "" {
		return nil, errors.New("consumer: Group is required")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("consumer: at least one topic is required")
	}
	if cfg.Retry.MaxAttempts < 1 {
		return nil, fmt.Errorf("consumer: Retry.MaxAttempts must be >= 1 but was %d", cfg.Retry.MaxAttempts)
	}
	if log == nil {
		log = slog.Default()
	}
	c := &Consumer{cfg: cfg, log: log, workers: map[topicPartition]*worker{},
		openBreakers: map[*breaker.Breaker]uint64{}}
	for _, t := range cfg.Topics {
		c.topics = append(c.topics, t, topics.Redrive(t, cfg.Group))
	}
	opts := []kgo.Opt{
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(c.topics...),
		kgo.AutoCommitMarks(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.lost),
	}
	opts = append(opts, producer.Options(cfg.Producer)...)
	opts = append(opts, cfg.ClientOptions...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	c.client = client
	c.proc = &processor{group: cfg.Group, handler: handler, retry: cfg.Retry, publish: c.publishDLT,
		sleep: sleepCtx, now: time.Now, log: log}
	return c, nil
}

func (c *Consumer) publishDLT(ctx context.Context, r *kgo.Record) error {
	return c.client.ProduceSync(ctx, r).FirstErr()
}

// Run consumes until ctx is done. It then stops the partition workers, commits what they finished and
// leaves the group.
func (c *Consumer) Run(ctx context.Context) {
	for {
		fetches := c.client.PollRecords(ctx, c.cfg.MaxPollRecords)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			break
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.Warn("fetch error", "topic", topic, "partition", partition, "error", err)
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) > 0 {
				c.dispatch(topicPartition{p.Topic, p.Partition}, p.Records)
			}
		})
		c.client.AllowRebalance()
	}
	c.stopWorkers(nil)
	c.commit(context.Background())
	c.client.CloseAllowingRebalance()
}

func (c *Consumer) dispatch(tp topicPartition, recs []*kgo.Record) {
	c.mu.Lock()
	w, ok := c.workers[tp]
	if !ok {
		w = c.startWorker(tp)
	}
	c.mu.Unlock()
	w.enqueue(recs)
}

func (c *Consumer) assigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, partitions := range assigned {
		for _, p := range partitions {
			if tp := (topicPartition{topic, p}); c.workers[tp] == nil {
				c.startWorker(tp)
			}
		}
	}
}

func (c *Consumer) revoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.stopWorkers(revoked)
	c.commit(ctx)
}

func (c *Consumer) lost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.stopWorkers(lost) // another member owns them now; committing would fail
}

func (c *Consumer) commit(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		c.log.Warn("committing offsets failed", "group", c.cfg.Group, "error", err)
	}
}

// startWorker starts the worker for tp. c.mu must be held.
func (c *Consumer) startWorker(tp topicPartition) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{c: c, tp: tp, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{})}
	c.workers[tp] = w
	go w.run()
	return w
}

// stopWorkers stops the workers of the given partitions (all of them when partitions is nil), waits for
// each to give up its current record, and clears any pause it set.
func (c *Consumer) stopWorkers(partitions map[string][]int32) {
	c.mu.Lock()
	var stopping []*worker
	for tp, w := range c.workers {
		if partitions == nil || slices.Contains(partitions[tp.topic], tp.partition) {
			stopping = append(stopping, w)
			delete(c.workers, tp)
		}
	}
	c.mu.Unlock()
	for _, w := range stopping {
		w.cancel()
	}
	for _, w := range stopping {
		<-w.done
		w.mu.Lock()
		if w.paused {
			w.paused = false
			c.client.ResumeFetchPartitions(w.tp.asMap())
		}
		w.mu.Unlock()
	}
}

// worker processes one partition's records in order.
type worker struct {
	c      *Consumer
	tp     topicPartition
	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	done   chan struct{}

	mu     sync.Mutex // guards queue and paused, and orders pause/resume calls
	queue  [][]*kgo.Record
	paused bool
}

// enqueue adds a polled batch without blocking the poll loop. A partition that falls behind is paused.
func (w *worker) enqueue(recs []*kgo.Record) {
	w.mu.Lock()
	w.queue = append(w.queue, recs)
	if !w.paused && len(w.queue) >= pauseAtQueuedBatches {
		w.paused = true
		w.c.client.PauseFetchPartitions(w.tp.asMap())
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// next returns the next batch, resuming the partition once the queue has drained.
func (w *worker) next() ([]*kgo.Record, bool) {
	for {
		w.mu.Lock()
		if len(w.queue) > 0 {
			batch := w.queue[0]
			w.queue = w.queue[1:]
			if w.paused && len(w.queue) == 0 {
				w.paused = false
				w.c.client.ResumeFetchPartitions(w.tp.asMap())
			}
			w.mu.Unlock()
			return batch, true
		}
		w.mu.Unlock()
		select {
		case <-w.wake:
		case <-w.ctx.Done():
			return nil, false
		}
	}
}

func (w *worker) run() {
	defer close(w.done)
	for {
		batch, ok := w.next()
		if !ok {
			return
		}
		for _, r := range batch {
			if !w.c.proc.process(w.ctx, r) {
				return
			}
			w.c.client.MarkCommitRecords(r)
		}
	}
}
```

- [ ] **Step 3: Run the tests**

Run: `go mod tidy && go vet ./... && go test -race -count=1 ./consumer/`

Expected: PASS with no races. Group joins take a few seconds per test.

The fields `pauseMu`, `openBreakers` and `breakerGen` stay unused until Task 12. If `TestPartitionsMoveToTheRemainingMember` is flaky, debug it with superpowers:systematic-debugging; do not lengthen timeouts blindly. It exercises the revoke path, which must commit after the workers stop.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): group consumer with a goroutine per partition and marked commits"
```

---
### Task 12: Pausing consumption while a circuit breaker is open

**Files:**
- Create: `libs/go/messaging/consumer/pause.go`
- Create: `libs/go/messaging/consumer/pause_test.go`

**Interfaces:**
- Consumes:
  - from Task 9: `breaker.New`, `(*Breaker).OnStateChange`, `State` and `OpenDelay`;
  - from Task 11: the fields `client`, `topics`, `pauseMu`, `openBreakers` and `breakerGen`.
- Produces: `(*Consumer).PauseWhileOpen(b *breaker.Breaker)`.

Behaviour (ADR-0036; it mirrors the Java `CircuitBreakerPartitionPauser`):
- While any bound breaker is open, fetching is paused for all the consumer's topics, including the redrive topics.
- Records already fetched stay in their workers and are retried every `OpenBreakerInterval`. They are never dead-lettered because of the breaker.
- A breaker counts as no longer open when it moves to half-open or closed, or when its open delay elapses. failsafe-go only moves to half-open on a call, so fetching resumes after the delay, letting a trial call through. If the trial fails, the breaker opens again and fetching pauses again.

- [ ] **Step 1: Write the failing tests**

`consumer/pause_test.go`:

```go
package consumer

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/topics"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

// idle returns a consumer that is never run; its client never connects.
func idle(t *testing.T) *Consumer {
	cfg := DefaultConfig("g1", "orders.v1")
	cfg.ClientOptions = []kgo.Opt{kgo.SeedBrokers("localhost:1")}
	c, err := New(cfg, func(context.Context, *kgo.Record) error { return nil }, nil)
	require.NoError(t, err)
	t.Cleanup(c.client.Close)
	return c
}

func paused(c *Consumer) []string {
	p := c.client.PauseFetchTopics() // no arguments: just report what is paused
	slices.Sort(p)
	return p
}

func TestFetchingPausesWhileAnyBreakerIsOpen(t *testing.T) {
	c := idle(t)
	a := breaker.New("a", breaker.DefaultConfig(), nil)
	b := breaker.New("b", breaker.DefaultConfig(), nil)

	c.breakerChanged(a, circuitbreaker.OpenState)
	require.Equal(t, []string{"orders.v1", "orders.v1.g1.redrive"}, paused(c))

	c.breakerChanged(b, circuitbreaker.OpenState)
	c.breakerChanged(a, circuitbreaker.ClosedState)
	require.NotEmpty(t, paused(c), "b is still open")

	c.breakerChanged(b, circuitbreaker.HalfOpenState)
	require.Empty(t, paused(c))
}

func TestFetchingResumesWhenTheOpenDelayElapses(t *testing.T) {
	c := idle(t)
	cfg := breaker.DefaultConfig()
	cfg.OpenDelay = 100 * time.Millisecond
	b := breaker.New("a", cfg, nil)

	c.breakerChanged(b, circuitbreaker.OpenState)
	require.NotEmpty(t, paused(c))

	require.Eventually(t, func() bool { return len(paused(c)) == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestPauseWhileOpenFollowsTheBreaker(t *testing.T) {
	cfg := breaker.DefaultConfig()
	cfg.FailureThreshold, cfg.FailureCapacity = 1, 1
	fail := func(context.Context) error { return errors.New("down") }

	alreadyOpen := breaker.New("a", cfg, nil)
	require.Error(t, alreadyOpen.Run(context.Background(), fail))
	c := idle(t)
	c.PauseWhileOpen(alreadyOpen)
	require.NotEmpty(t, paused(c), "a breaker that is already open pauses at once")

	later := breaker.New("b", cfg, nil)
	d := idle(t)
	d.PauseWhileOpen(later)
	require.Empty(t, paused(d))
	require.Error(t, later.Run(context.Background(), fail))
	require.Eventually(t, func() bool { return len(paused(d)) > 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestAConsumerWaitsOutAnOutageWithoutDeadLettering(t *testing.T) {
	topic, group := setup(t)
	b := breaker.New("dependency", breaker.Config{FailureThreshold: 2, FailureCapacity: 2,
		SlowCall: 5 * time.Second, OpenDelay: 2 * time.Second, HalfOpenSuccesses: 1, HalfOpenCalls: 1}, nil)
	var down atomic.Bool
	down.Store(true)
	var done collector
	cfg := DefaultConfig(group, topic)
	cfg.Retry = fastRetry()
	cfg.Retry.MaxAttempts = 5
	c, _ := run(t, cfg, func(ctx context.Context, r *kgo.Record) error {
		return b.Run(ctx, func(context.Context) error {
			if down.Load() {
				return errors.New("dependency down")
			}
			done.add(string(r.Value))
			return nil
		})
	})
	c.PauseWhileOpen(b)

	produce(t, topic, "k", "1", "k", "2", "k", "3", "k", "4", "k", "5")
	require.Eventually(t, func() bool { return slices.Contains(paused(c), topic) }, 60*time.Second, 20*time.Millisecond)

	down.Store(false)

	require.Eventually(t, func() bool { return len(done.snapshot()) == 5 }, 60*time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"1", "2", "3", "4", "5"}, done.snapshot())
	require.Empty(t, testkit.ReadAll(t, topics.DLT(topic, group), 1, 3*time.Second))
	require.Eventually(t, func() bool { return len(paused(c)) == 0 }, 10*time.Second, 20*time.Millisecond)
}
```

Run: `go test ./consumer/ -run 'Breaker|Pause|Outage|OpenDelay'`. Expected: FAIL (`c.breakerChanged undefined`).

- [ ] **Step 2: Implement pausing**

`consumer/pause.go`:

```go
package consumer

import (
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
)

// PauseWhileOpen pauses fetching from all the consumer's topics while b is open (ADR-0036). Fetching
// resumes when b leaves the open state or its open delay elapses, so a trial call can reach the
// dependency; if the trial fails, b opens again and fetching pauses again. Records already fetched are
// retried meanwhile and are never dead-lettered because of the breaker. Wrap the handler's calls to the
// dependency in b.Run.
func (c *Consumer) PauseWhileOpen(b *breaker.Breaker) {
	b.OnStateChange(func(s circuitbreaker.State) { c.breakerChanged(b, s) })
	if b.State() == circuitbreaker.OpenState {
		c.breakerChanged(b, circuitbreaker.OpenState)
	}
}

func (c *Consumer) breakerChanged(b *breaker.Breaker, s circuitbreaker.State) {
	c.pauseMu.Lock()
	defer c.pauseMu.Unlock()
	wasPaused := len(c.openBreakers) > 0
	if s == circuitbreaker.OpenState {
		c.breakerGen++
		gen := c.breakerGen
		c.openBreakers[b] = gen
		time.AfterFunc(b.OpenDelay(), func() { c.openDelayElapsed(b, gen) })
	} else {
		delete(c.openBreakers, b)
	}
	c.applyPause(wasPaused)
}

// openDelayElapsed treats b as no longer open, unless it has opened again since.
func (c *Consumer) openDelayElapsed(b *breaker.Breaker, gen uint64) {
	c.pauseMu.Lock()
	defer c.pauseMu.Unlock()
	wasPaused := len(c.openBreakers) > 0
	if c.openBreakers[b] == gen {
		delete(c.openBreakers, b)
	}
	c.applyPause(wasPaused)
}

// applyPause pauses or resumes fetching when the set of open breakers becomes non-empty or empty.
// c.pauseMu must be held.
func (c *Consumer) applyPause(wasPaused bool) {
	switch isPaused := len(c.openBreakers) > 0; {
	case isPaused && !wasPaused:
		c.client.PauseFetchTopics(c.topics...)
		c.log.Warn("circuit breaker open; consumption paused", "group", c.cfg.Group)
	case !isPaused && wasPaused:
		c.client.ResumeFetchTopics(c.topics...)
		c.log.Info("consumption resumed", "group", c.cfg.Group)
	}
}
```

- [ ] **Step 3: Run the tests**

Run: `go vet ./... && go test -race -count=1 ./consumer/`. Expected: PASS with no races.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging
git commit -m "feat(messaging-go): pause consumption while a circuit breaker is open"
```

---

### Task 13: Java library writes the shared DLT headers

**Files:**
- Create: `libs/java/messaging/src/main/java/com/bograh/streaming/messaging/consumer/DeadLetterHeaders.java`
- Modify: `libs/java/messaging/src/main/java/com/bograh/streaming/messaging/consumer/MessagingErrorHandlers.java`
- Create: `libs/java/messaging/src/test/java/com/bograh/streaming/messaging/consumer/DeadLetterHeadersTest.java`
- Modify: `libs/java/messaging/src/test/java/com/bograh/streaming/messaging/consumer/ErrorHandlingTest.java`
- Modify: `libs/java/messaging/README.md`

**Interfaces:**
- Produces `DeadLetterHeaders`. Its public constants hold the header names. These package-private methods are used by `MessagingErrorHandlers`:
  - `build(ConsumerRecord<?, ?>, String group, Throwable error, int attempts, Instant failedAt)`
  - `listenerError(Throwable)`
  - `keepLastOnly(Headers)`
  - `truncate(String)`

Run Java commands from `libs/java/messaging` with `source "$HOME/.sdkman/bin/sdkman-init.sh" && ./mvnw -B …`.

- [ ] **Step 1: Write the failing tests**

`DeadLetterHeadersTest.java`:

```java
package com.bograh.streaming.messaging.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ListenerExecutionFailedException;

class DeadLetterHeadersTest {

  private static String value(Headers headers, String name) {
    return new String(headers.lastHeader(name).value(), UTF_8);
  }

  @Test
  void buildsTheSharedTextHeaders() {
    var record = new ConsumerRecord<>("orders.v1", 2, 41L, "order-1", new byte[] {1});
    Headers h = DeadLetterHeaders.build(record, "billing", new IllegalStateException("db timeout"), 5,
        Instant.parse("2026-10-23T09:00:00Z"));

    assertThat(value(h, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo("orders.v1");
    assertThat(value(h, DeadLetterHeaders.ORIGINAL_PARTITION)).isEqualTo("2");
    assertThat(value(h, DeadLetterHeaders.ORIGINAL_OFFSET)).isEqualTo("41");
    assertThat(value(h, DeadLetterHeaders.CONSUMER_GROUP)).isEqualTo("billing");
    assertThat(value(h, DeadLetterHeaders.ERROR_CLASS)).isEqualTo("java.lang.IllegalStateException");
    assertThat(value(h, DeadLetterHeaders.ERROR_MESSAGE)).isEqualTo("db timeout");
    assertThat(value(h, DeadLetterHeaders.ATTEMPTS)).isEqualTo("5");
    assertThat(value(h, DeadLetterHeaders.FAILED_AT)).isEqualTo("2026-10-23T09:00:00Z");
  }

  @Test
  void unwrapsSpringsListenerException() {
    var cause = new PermanentEventException("bad payload");
    assertThat(DeadLetterHeaders.listenerError(new ListenerExecutionFailedException("listener failed", cause)))
        .isSameAs(cause);
  }

  @Test
  void keepsOnlyTheLastOfEachDltHeader() {
    Headers headers = new RecordHeaders();
    headers.add("event-id", "e1".getBytes(UTF_8));
    headers.add(DeadLetterHeaders.ATTEMPTS, "5".getBytes(UTF_8));
    headers.add(DeadLetterHeaders.ATTEMPTS, "1".getBytes(UTF_8));

    DeadLetterHeaders.keepLastOnly(headers);

    assertThat(headers.headers(DeadLetterHeaders.ATTEMPTS)).hasSize(1);
    assertThat(value(headers, DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
    assertThat(value(headers, "event-id")).isEqualTo("e1");
  }

  @Test
  void truncatesLongMessagesToValidUtf8() {
    String message = "é".repeat(3000); // 6,000 bytes
    String truncated = DeadLetterHeaders.truncate(message);
    assertThat(truncated.getBytes(UTF_8).length).isLessThanOrEqualTo(4000);
    assertThat(message).startsWith(truncated);
  }
}
```

In `ErrorHandlingTest.java`:

- Add the imports `static java.nio.charset.StandardCharsets.UTF_8` and `java.time.Instant`, and this helper:

```java
  private static String header(ConsumerRecord<?, ?> record, String name) {
    var h = record.headers().lastHeader(name);
    return h == null ? null : new String(h.value(), UTF_8);
  }
```

- In `permanentFailureGoesStraightToGroupDlt`, replace `assertThat(dlt.headers().lastHeader("kafka_dlt-original-topic")).isNotNull();` with:

```java
    assertThat(header(dlt, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo(TOPIC);
    assertThat(header(dlt, DeadLetterHeaders.ORIGINAL_OFFSET)).matches("\\d+");
    assertThat(header(dlt, DeadLetterHeaders.CONSUMER_GROUP)).isEqualTo(GROUP);
    assertThat(header(dlt, DeadLetterHeaders.ERROR_CLASS)).isEqualTo(PermanentEventException.class.getName());
    assertThat(header(dlt, DeadLetterHeaders.ERROR_MESSAGE)).isEqualTo("bad payload");
    assertThat(header(dlt, DeadLetterHeaders.ATTEMPTS)).isEqualTo("1");
    assertThat(Instant.parse(header(dlt, DeadLetterHeaders.FAILED_AT))).isBefore(Instant.now().plusSeconds(1));
    assertThat(dlt.headers().lastHeader("kafka_dlt-original-topic")).isNull();
```

- In `transientFailureIsRetriedFiveTimesThenDeadLettered`, after the key assertion:

```java
    var dlt = onlyDltRecordFor("transient-1");
    assertThat(header(dlt, DeadLetterHeaders.ATTEMPTS)).isEqualTo("5");
    assertThat(header(dlt, DeadLetterHeaders.ERROR_CLASS)).isEqualTo("java.lang.IllegalStateException");
```

- In `failureFromRedriveTopicGoesToOriginalTopicsDlt`, replace `assertThat(onlyDltRecordFor("permanent-redrive")).isNotNull();` with:

```java
    assertThat(header(onlyDltRecordFor("permanent-redrive"), DeadLetterHeaders.ORIGINAL_TOPIC))
        .isEqualTo(TOPIC + "." + GROUP + ".redrive");
```

Run: `./mvnw -B -q test -Dtest='DeadLetterHeadersTest,ErrorHandlingTest'`. Expected: compilation failure (`DeadLetterHeaders` does not exist).

- [ ] **Step 2: Implement `DeadLetterHeaders`**

`DeadLetterHeaders.java`:

```java
package com.bograh.streaming.messaging.consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.KafkaException;

/** Text headers added to dead-lettered records, shared with the Go library (ADR-0093). */
public final class DeadLetterHeaders {
  public static final String ORIGINAL_TOPIC = "dlt-original-topic";
  public static final String ORIGINAL_PARTITION = "dlt-original-partition";
  public static final String ORIGINAL_OFFSET = "dlt-original-offset";
  public static final String CONSUMER_GROUP = "dlt-consumer-group";
  public static final String ERROR_CLASS = "dlt-error-class";
  public static final String ERROR_MESSAGE = "dlt-error-message";
  public static final String ATTEMPTS = "dlt-attempts";
  public static final String FAILED_AT = "dlt-failed-at";

  static final List<String> NAMES = List.of(ORIGINAL_TOPIC, ORIGINAL_PARTITION, ORIGINAL_OFFSET,
      CONSUMER_GROUP, ERROR_CLASS, ERROR_MESSAGE, ATTEMPTS, FAILED_AT);
  static final int MAX_ERROR_MESSAGE_BYTES = 4000;

  private DeadLetterHeaders() {}

  static Headers build(ConsumerRecord<?, ?> record, String group, Throwable error, int attempts, Instant failedAt) {
    Headers headers = new RecordHeaders();
    add(headers, ORIGINAL_TOPIC, record.topic());
    add(headers, ORIGINAL_PARTITION, Integer.toString(record.partition()));
    add(headers, ORIGINAL_OFFSET, Long.toString(record.offset()));
    add(headers, CONSUMER_GROUP, group);
    add(headers, ERROR_CLASS, error.getClass().getName());
    add(headers, ERROR_MESSAGE, truncate(String.valueOf(error.getMessage())));
    add(headers, ATTEMPTS, Integer.toString(attempts));
    add(headers, FAILED_AT, failedAt.toString());
    return headers;
  }

  /** The exception the listener threw, without Spring's wrappers. */
  static Throwable listenerError(Throwable ex) {
    Throwable t = ex;
    while (t instanceof KafkaException && t.getCause() != null) {
      t = t.getCause();
    }
    return t;
  }

  /** A redriven record already carries dlt-* headers; keep only the newest of each. */
  static void keepLastOnly(Headers headers) {
    for (String name : NAMES) {
      Header last = headers.lastHeader(name);
      if (last != null) {
        headers.remove(name);
        headers.add(last);
      }
    }
  }

  static String truncate(String message) {
    byte[] bytes = message.getBytes(UTF_8);
    if (bytes.length <= MAX_ERROR_MESSAGE_BYTES) return message;
    try {
      return UTF_8.newDecoder().onMalformedInput(CodingErrorAction.IGNORE)
          .decode(ByteBuffer.wrap(bytes, 0, MAX_ERROR_MESSAGE_BYTES)).toString();
    } catch (CharacterCodingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static void add(Headers headers, String name, String value) {
    headers.add(name, value.getBytes(UTF_8));
  }
}
```

- [ ] **Step 3: Use it in the recoverer**

In `MessagingErrorHandlers.java`:
- Add the imports `java.time.Instant`, `org.apache.kafka.clients.consumer.ConsumerRecord`, `org.apache.kafka.clients.producer.ProducerRecord` and `org.apache.kafka.common.header.Headers`.
- Replace the recoverer construction with the code below. The back-off and classification code after it is unchanged:

```java
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template, (record, ex) -> {
      String group = consumerGroup();
      return new TopicPartition(DeadLetterTopics.dlt(DeadLetterTopics.originalTopic(record.topic(), group), group), -1);
    }) {
      @Override
      protected ProducerRecord<Object, Object> createProducerRecord(ConsumerRecord<?, ?> record,
          TopicPartition topicPartition, Headers headers, byte[] key, byte[] value) {
        DeadLetterHeaders.keepLastOnly(headers);
        return super.createProducerRecord(record, topicPartition, headers, key, value);
      }
    };
    // ADR-0093: the project's text headers instead of Spring's kafka_dlt-* ones.
    recoverer.excludeHeader(DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd.values());
    recoverer.setHeadersFunction((record, ex) -> {
      Throwable error = DeadLetterHeaders.listenerError(ex);
      int attempts = isPermanent(error) ? 1 : config.maxAttempts();
      return DeadLetterHeaders.build(record, consumerGroup(), error, attempts, Instant.now());
    });
```

Then add these helpers next to `causedBy`:

```java
  private static String consumerGroup() {
    String group = KafkaUtils.getConsumerGroupId();
    if (group == null) {
      throw new IllegalStateException("No consumer group on the listener thread; cannot name the DLT");
    }
    return group;
  }

  /** Mirrors the not-retryable exceptions below: dead-lettered on the first attempt. */
  static boolean isPermanent(Throwable error) {
    return causedBy(error, PermanentEventException.class) || causedBy(error, InvalidProtocolBufferException.class);
  }
```

- [ ] **Step 4: Document the headers**

In `libs/java/messaging/README.md`, add this section after the "Circuit breakers" section:

```markdown
### Dead-letter headers

A dead-lettered record keeps its key, value and headers and gains UTF-8 text headers shared with the Go
library (ADR-0093): `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`,
`dlt-consumer-group`, `dlt-error-class`, `dlt-error-message` (at most 4,000 bytes), `dlt-attempts`
(1 for a permanent failure, otherwise `max-attempts`) and `dlt-failed-at`. Spring's `kafka_dlt-*`
headers are not written. Constants are in `DeadLetterHeaders`.
```

- [ ] **Step 5: Run the full Java build**

Run: `./mvnw -B verify`. Expected: `BUILD SUCCESS`. The test count goes up by the 4 new `DeadLetterHeadersTest` tests, and there are no failures.

- [ ] **Step 6: Commit**

```bash
git add libs/java/messaging
git commit -m "feat(messaging-java): write the shared text DLT headers (ADR-0093)"
```

---

### Task 14: README and CI workflow

**Files:**
- Create: `libs/go/messaging/README.md`
- Create: `.github/workflows/libs-go-messaging.yml`

- [ ] **Step 1: Write the README**

`libs/go/messaging/README.md`:

````markdown
# messaging (Go)

Shared messaging plumbing for the Go services (ADR-0073). It gives the same guarantees as the Java
library and uses the same tables (ADR-0091). There is no auto-wiring, so services build the pieces
they need in `main`.

```go
import "github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/..."
```

Add it from inside the monorepo with a `replace` directive, as for the contracts module (ADR-0041):

```
require github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging v0.0.0
replace github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging => ../libs/go/messaging
```

## What you get

| Concern | API | Decisions |
|---|---|---|
| Library tables | `schema.Migrate(ctx, pool)`, after the service's own goose migrations | ADR-0087, 0088, 0092 |
| Publish an event | `outbox.InTx(ctx, func(ctx, tx) error { …tx.Exec state change…; tx.Append(ctx, topic, entityID, msg) })` | ADR-0034, 0082 |
| Immediate publish after commit; sweeper; 3-day purge | `go outbox.Run(ctx)` | ADR-0081, 0084 |
| Record headers (`event-id`, `event-type`, `occurred-at`, `producer`, `traceparent`) | automatic; read with `event.ParseMetadata(r)` | ADR-0076, 0068 |
| Idempotent DB side effects | `if ok, _ := inbox.FirstDelivery(ctx, tx, group, meta.EventID); ok { …effect… }` in one transaction; `go inbox.RunPurger(ctx, pool, inbox.DefaultConfig(), log)` | ADR-0035, 0085 |
| Consume with retries → `<topic>.<group>.dlt` | `consumer.New(consumer.DefaultConfig(group, topics...), handler, log)` then `Run(ctx)`; return `event.Permanent(err)` for permanent failures | ADR-0036, 0055, 0089, 0090 |
| Redrive | automatic: the consumer also reads `<topic>.<group>.redrive` | ADR-0056 |
| Pause on an open breaker | `b := breaker.New(name, breaker.DefaultConfig(), log)`; `c.PauseWhileOpen(b)`; call the dependency through `b.Run` | ADR-0036, 0038, 0086 |

## Wiring

```go
pool, _ := pgxpool.New(ctx, dsn)
// 1. the service's own migrations (goose, default history table), then:
if err := schema.Migrate(ctx, pool); err != nil { … }

otel.SetTextMapPropagator(propagation.TraceContext{}) // or the OTel SDK setup; needed for traceparent

client, _ := kgo.NewClient(append(producer.Options(producer.DefaultConfig()), kgo.SeedBrokers(brokers...))...)
ob := outbox.New(pool, client, "transcoder", outbox.DefaultConfig(), log)
go ob.Run(ctx)
go inbox.RunPurger(ctx, pool, inbox.DefaultConfig(), log)

cfg := consumer.DefaultConfig("transcoder", "video.video-uploaded.v1")
cfg.ClientOptions = []kgo.Opt{kgo.SeedBrokers(brokers...)}
c, _ := consumer.New(cfg, handle, log)
c.PauseWhileOpen(storageBreaker)
c.Run(ctx) // blocks until ctx is done, then commits and leaves the group
```

A handler parses the Protobuf value itself. A parse error is permanent:

```go
func handle(ctx context.Context, r *kgo.Record) error {
	meta, err := event.ParseMetadata(r)
	if err != nil {
		return err // permanent
	}
	var msg videov1.VideoUploaded
	if err := proto.Unmarshal(r.Value, &msg); err != nil {
		return err // permanent
	}
	return storageBreaker.Run(ctx, func(ctx context.Context) error { … })
}
```

## Behaviour to know

- **Processing:**
  - Each assigned partition is processed on its own goroutine, in order.
  - A record is committed once it is handled or dead-lettered. A crash redelivers records handled since the last periodic commit, so handlers must be idempotent (ADR-0035).
  - A partition whose worker falls 4 polled batches behind is paused until it catches up.
- **Retries:**
  - 5 attempts with backoff of 500 ms ×2, capped at 10 s, ±20 %.
  - A permanent failure goes straight to the DLT.
  - `breaker.ErrOpen` is retried every second and restarts the count, so an outage never dead-letters a record.
- **DLT headers** (ADR-0093): the original headers are kept, and `dlt-original-topic`, `dlt-original-partition`, `dlt-original-offset`, `dlt-consumer-group`, `dlt-error-class`, `dlt-error-message`, `dlt-attempts` and `dlt-failed-at` are added as text.
- **Ordering per key** is best-effort across failures. An outbox batch stops at its first failure, and later rows may be re-sent by the sweeper, so consumers use version guards (ADR-0034).
- **Topics must exist.** That includes each group's `.dlt` and `.redrive` topics, listed in `deploy/compose/kafka/topics.conf` (ADR-0078). Auto-creation is off.
- **A new consumer group starts from the earliest offset** (franz-go's default). Override it with `kgo.ConsumeResetOffset` in `ClientOptions`.
- **Circuit breaker:** failsafe-go has no slow-call rate. A success slower than `SlowCall` is counted as a failure instead.

## Settings (defaults from ADR-0086)

| Config | Defaults |
|---|---|
| `outbox.Config` | sweep 5 s, grace 10 s, batch 100, 4 workers, queue 1,000, ack timeout 35 s, purge hourly (first after 1 min), retention 72 h |
| `inbox.Config` | purge daily (first after 1 min), retention 35 days |
| `consumer.RetryConfig` | 500 ms, ×2, max 10 s, jitter 100 ms, 5 attempts, open-breaker retry 1 s |
| `producer.Config` | delivery timeout 30 s, request timeout 10 s |
| `breaker.Config` | 10 failures in 20 calls, slow call 5 s, open 30 s, 2 of 3 half-open successes |

## Tests

`go test -race ./...` starts Postgres 18 and Kafka 4.4 containers, so it needs Docker.
````

- [ ] **Step 2: Write the CI workflow**

`.github/workflows/libs-go-messaging.yml`:

```yaml
name: libs-go-messaging
on:
  push:
    branches: [main]
    paths: ["libs/go/messaging/**", ".github/workflows/libs-go-messaging.yml", ".github/actions/**"]
  pull_request:
    paths: ["libs/go/messaging/**", ".github/workflows/libs-go-messaging.yml", ".github/actions/**"]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v5
      - uses: ./.github/actions/setup-go126
        with:
          cache-dependency-path: libs/go/messaging/go.sum
      - run: go vet ./...
        working-directory: libs/go/messaging
      # -p 2 limits how many packages, each with its own containers, run at once on the runner.
      - run: go test -race -count=1 -p 2 ./...
        working-directory: libs/go/messaging
```

- [ ] **Step 3: Verify everything**

```bash
cd libs/go/messaging && go mod tidy && git diff --exit-code go.mod go.sum && gofmt -l . && go vet ./... && go test -race -count=1 -p 2 ./...
command -v actionlint >/dev/null && actionlint .github/workflows/libs-go-messaging.yml
```

Expected: `gofmt -l` prints nothing, every package is `ok`, and actionlint is silent if it is installed.

- [ ] **Step 4: Commit**

```bash
git add libs/go/messaging/README.md .github/workflows/libs-go-messaging.yml
git commit -m "docs(messaging-go): usage guide and CI workflow"
```
