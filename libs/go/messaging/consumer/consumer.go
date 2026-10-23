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
	Topics         []string // the consumer also reads each topic's redrive topic (ADR-0056)
	Retry          RetryConfig
	Producer       producer.Config // for dead-letter publishing (ADR-0083)
	MaxPollRecords int
	ClientOptions  []kgo.Opt // seed brokers, TLS, SASL, client ID…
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

func (tp topicPartition) asMap() map[string][]int32 {
	return map[string][]int32{tp.topic: {tp.partition}}
}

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
		if w.ctx.Err() != nil {
			return nil, false
		}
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
			if w.ctx.Err() != nil {
				return
			}
			if !w.c.proc.process(w.ctx, r) {
				return
			}
			w.c.client.MarkCommitRecords(r)
		}
	}
}
