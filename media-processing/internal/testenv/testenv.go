// Package testenv starts the containers the media-processing tests share (Postgres, Kafka, SeaweedFS)
// and offers helpers for topics, buckets, events and test videos. Import it only from tests.
package testenv

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/event"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

const (
	PostgresImage  = "postgres:18.6-alpine"
	KafkaImage     = "apache/kafka:4.4.0"
	SeaweedImage   = "chrislusf/seaweedfs:4.48"
	AccessKey      = "devaccesskey"
	SecretKey      = "devsecretkey"
	UploadsBucket  = "uploads"
	MediaBucket    = "media"
	kafkaStartFile = "/tmp/testcontainers_start.sh"
)

// The reaper is off for the same reason as in the messaging library's testkit: go test runs packages
// one after another under one session, and the reaper would remove the next package's containers.
func init() {
	if _, ok := os.LookupEnv("TESTCONTAINERS_RYUK_DISABLED"); !ok {
		_ = os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	}
}

var (
	mu         sync.Mutex
	started    []testcontainers.Container
	pgDSN      string
	brokers    string
	s3Endpoint string
)

// Main runs the package's tests, then stops the containers they started. Call it from TestMain.
func Main(m *testing.M) {
	code := m.Run()
	mu.Lock()
	cs := started
	mu.Unlock()
	for _, c := range cs {
		_ = c.Terminate(context.Background())
	}
	os.Exit(code)
}

// repoRoot is the repository root, found from this file's location.
func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..")
}

// DatabaseURL creates an empty database for the calling test and returns its URL.
func DatabaseURL(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	mu.Lock()
	if pgDSN == "" {
		c, err := postgres.Run(ctx, PostgresImage, postgres.WithDatabase("media"),
			postgres.WithUsername("media"), postgres.WithPassword("media"), postgres.BasicWaitStrategies())
		if err != nil {
			mu.Unlock()
			t.Fatalf("start postgres: %v", err)
		}
		started = append(started, c)
		dsn, err := c.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			mu.Unlock()
			t.Fatal(err)
		}
		pgDSN = dsn
	}
	dsn := pgDSN
	mu.Unlock()

	name := "t_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "create database "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("postgres://media:media@%s:%d/%s?sslmode=disable", cfg.Host, cfg.Port, name)
}

// Brokers returns the shared broker's address, starting Kafka on first use.
func Brokers(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if brokers == "" {
		c, addr, err := startKafka(context.Background())
		if err != nil {
			t.Fatalf("start kafka: %v", err)
		}
		started = append(started, c)
		brokers = addr
	}
	return brokers
}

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
		testcontainers.WithCmd("-c", "while [ ! -f "+kafkaStartFile+" ]; do sleep 0.1; done; . "+kafkaStartFile+"; exec /etc/kafka/docker/run"),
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
				if err := c.CopyToContainer(ctx, []byte(script), kafkaStartFile, 0o644); err != nil {
					return err
				}
				return wait.ForLog("Kafka Server started").WaitUntilReady(ctx, c)
			}},
		}),
	)
	return c, addr, err
}

// Client returns a Kafka client for the shared broker, closed when the test ends.
func Client(t testing.TB, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(Brokers(t))}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// CreatePipelineTopics creates every topic in deploy/compose/kafka/topics.conf (ADR-0078) that does not
// exist yet, and waits until each is visible with all partitions led.
func CreatePipelineTopics(t testing.TB) {
	t.Helper()
	f, err := os.Open(filepath.Join(repoRoot(), "deploy", "compose", "kafka", "topics.conf"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	type spec struct {
		name       string
		partitions int32
	}
	var specs []spec
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		var p int32 = 3
		if len(fields) > 1 {
			fmt.Sscan(fields[1], &p)
		}
		specs = append(specs, spec{fields[0], p})
	}
	adm := kadm.NewClient(Client(t))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, s := range specs {
		resp, err := adm.CreateTopic(ctx, s.partitions, 1, nil, s.name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			t.Fatalf("create topic %s: %v", s.name, err)
		}
	}
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.name
	}
	for {
		details, err := adm.ListTopics(ctx, names...)
		if err == nil && allLed(details, names) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("pipeline topics not ready: %v", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func allLed(details kadm.TopicDetails, names []string) bool {
	for _, n := range names {
		d, ok := details[n]
		if !ok || d.Err != nil || len(d.Partitions) == 0 {
			return false
		}
		for _, p := range d.Partitions {
			if p.Err != nil || p.Leader < 0 {
				return false
			}
		}
	}
	return true
}

// Publish produces msg with the library's event headers, as Video's outbox would, and returns its event ID.
func Publish(t testing.TB, topic, key string, msg proto.Message) uuid.UUID {
	t.Helper()
	value, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return PublishRaw(t, topic, key, value, string(msg.ProtoReflect().Descriptor().FullName()))
}

// PublishRaw produces value with the library's event headers.
func PublishRaw(t testing.TB, topic, key string, value []byte, eventType string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	rec := &kgo.Record{Topic: topic, Key: []byte(key), Value: value, Headers: []kgo.RecordHeader{
		{Key: event.HeaderEventID, Value: []byte(id.String())},
		{Key: event.HeaderEventType, Value: []byte(eventType)},
		{Key: event.HeaderOccurredAt, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		{Key: event.HeaderProducer, Value: []byte("test")},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Client(t).ProduceSync(ctx, rec).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	return id
}

// ReadUntil reads topic from the start and returns the records with key once want of them have
// arrived, or whatever arrived before timeout.
func ReadUntil(t testing.TB, topic, key string, want int, timeout time.Duration) []*kgo.Record {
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
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == key {
				out = append(out, r)
			}
		})
	}
	return out
}

// S3Endpoint returns the SeaweedFS S3 endpoint, starting it on first use.
func S3Endpoint(t testing.TB) string {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if s3Endpoint == "" {
		ctx := context.Background()
		c, err := testcontainers.Run(ctx, SeaweedImage,
			testcontainers.WithCmd("server", "-dir=/data", "-s3", "-s3.port=8333",
				"-s3.config=/etc/seaweedfs/s3.json", "-master.volumeSizeLimitMB=128", "-volume.max=100"),
			testcontainers.WithExposedPorts("8333/tcp"),
			testcontainers.WithFiles(testcontainers.ContainerFile{
				HostFilePath:      filepath.Join(repoRoot(), "deploy", "compose", "seaweedfs", "s3.json"),
				ContainerFilePath: "/etc/seaweedfs/s3.json", FileMode: 0o644}),
			testcontainers.WithWaitStrategy(wait.ForLog("Start Seaweed S3 API Server").WithStartupTimeout(2*time.Minute)),
		)
		if err != nil {
			t.Fatalf("start seaweedfs: %v", err)
		}
		started = append(started, c)
		host, err := c.Host(ctx)
		if err != nil {
			t.Fatal(err)
		}
		port, err := c.MappedPort(ctx, "8333/tcp")
		if err != nil {
			t.Fatal(err)
		}
		s3Endpoint = fmt.Sprintf("http://%s:%s", host, port.Port())
	}
	return s3Endpoint
}

// S3 returns a plain client for test setup and assertions.
func S3(t testing.TB) *s3.Client {
	t.Helper()
	endpoint := S3Endpoint(t)
	return s3.New(s3.Options{
		Region:                     "us-east-1",
		Credentials:                credentials.NewStaticCredentialsProvider(AccessKey, SecretKey, ""),
		BaseEndpoint:               aws.String(endpoint),
		UsePathStyle:               true,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})
}

// CreateBuckets creates the uploads and media buckets. The S3 gateway answers before the filer can
// write, so it retries.
func CreateBuckets(t testing.TB) {
	t.Helper()
	client := S3(t)
	for _, b := range []string{UploadsBucket, MediaBucket} {
		var last error
		for i := 0; i < 30; i++ {
			_, err := client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(b)})
			if err == nil || strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") || strings.Contains(err.Error(), "BucketAlreadyExists") {
				last = nil
				break
			}
			last = err
			time.Sleep(time.Second)
		}
		if last != nil {
			t.Fatalf("create bucket %s: %v", b, last)
		}
	}
}

// RequireFFmpeg fails the test when ffmpeg or ffprobe is missing from PATH.
func RequireFFmpeg(t testing.TB) {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Fatalf("%s is not on PATH: install ffmpeg (sudo apt install -y ffmpeg)", bin)
		}
	}
}

// VideoSpec describes a generated test video.
type VideoSpec struct {
	Seconds       float64
	Width, Height int
	Audio         bool
}

// MakeVideo writes an H.264 MP4 test pattern (with a sine tone when Audio is set) and returns its path.
func MakeVideo(t testing.TB, dir string, v VideoSpec) string {
	t.Helper()
	RequireFFmpeg(t)
	out := filepath.Join(dir, fmt.Sprintf("src-%dx%d-%v.mp4", v.Width, v.Height, v.Audio))
	args := []string{"-nostdin", "-y", "-loglevel", "error",
		"-f", "lavfi", "-i", fmt.Sprintf("testsrc=size=%dx%d:rate=25:duration=%g", v.Width, v.Height, v.Seconds)}
	if v.Audio {
		args = append(args, "-f", "lavfi", "-i", fmt.Sprintf("sine=frequency=440:duration=%g", v.Seconds), "-c:a", "aac")
	}
	args = append(args, "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-shortest", out)
	if b, err := exec.Command("ffmpeg", args...).CombinedOutput(); err != nil {
		t.Fatalf("make video: %v: %s", err, b)
	}
	return out
}
