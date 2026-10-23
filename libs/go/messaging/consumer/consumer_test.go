package consumer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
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

	c2, _ := run(t, cfg, collect(&got))
	require.Eventually(t, func() bool {
		c2.mu.Lock()
		n := len(c2.workers)
		c2.mu.Unlock()
		return n > 0
	}, 60*time.Second, 50*time.Millisecond)
	stopFirst()
	produceN("b")

	require.Eventually(t, func() bool { return got.distinct() == 60 }, 90*time.Second, 50*time.Millisecond)
	time.Sleep(2 * time.Second)
	require.Len(t, got.snapshot(), 60, "a record was processed twice: a partition moved before its offsets were committed")
}

func TestAStoppedWorkerProcessesNoFurtherRecords(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	h := func(_ context.Context, _ *kgo.Record) error {
		if calls.Add(1) == 1 {
			<-release
		}
		return nil
	}
	cfg := DefaultConfig("g1", "orders.v1")
	cfg.ClientOptions = []kgo.Opt{kgo.SeedBrokers("localhost:1")}
	c, err := New(cfg, h, nil)
	require.NoError(t, err)
	t.Cleanup(c.client.Close)

	c.mu.Lock()
	w := c.startWorker(topicPartition{"orders.v1", 0})
	c.mu.Unlock()
	recs := make([]*kgo.Record, 5)
	for i := range recs {
		recs[i] = &kgo.Record{Topic: "orders.v1"}
	}
	w.enqueue(recs)

	require.Eventually(t, func() bool { return calls.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	stopped := make(chan struct{})
	go func() { c.stopWorkers(nil); close(stopped) }()
	<-w.ctx.Done() // the stop has cancelled the worker
	close(release)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("stopWorkers did not return")
	}
	require.EqualValues(t, 1, calls.Load())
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
