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
