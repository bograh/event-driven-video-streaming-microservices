// Package app wires a deployable: database, outbox, storage, the two consumers, the tombstone purge
// and the health endpoint (spec §5).
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/breaker"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/consumer"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/outbox"
	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/producer"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/config"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/db"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/ffmpeg"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/jobs"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/storage"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/telemetry"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/topic"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Deps are what a deployable's work needs.
type Deps struct {
	Config  config.Config
	Uploads *storage.Bucket
	Media   *storage.Bucket
	Limiter *ffmpeg.Limiter
	Log     *slog.Logger
}

// Deployable is the transcoder or the thumbnailer. Name is its schema, consumer group and producer name.
type Deployable struct {
	Name string
	Spec func(Deps) jobs.Spec
}

// Run starts the deployable and blocks until ctx is done, then stops consumers before closing the
// outbox, Kafka client and pool.
func Run(ctx context.Context, cfg config.Config, d Deployable, log *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	shutdownTelemetry, err := telemetry.Setup(ctx, d.Name)
	if err != nil {
		return fmt.Errorf("telemetry: %w", err)
	}
	defer func() {
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer scancel()
		_ = shutdownTelemetry(sctx)
	}()

	pool, err := db.Open(ctx, cfg.DatabaseURL, d.Name)
	if err != nil {
		return err
	}
	defer pool.Close()
	client, err := kgo.NewClient(append(producer.Options(producer.DefaultConfig()), kgo.SeedBrokers(cfg.KafkaBrokers...))...)
	if err != nil {
		return err
	}
	defer client.Close()
	ob, err := outbox.New(pool, client, d.Name, outbox.DefaultConfig(), log)
	if err != nil {
		return err
	}

	storageBreaker := breaker.New("storage", breaker.DefaultConfig(), log)
	s3 := storage.New(storage.Config{Endpoint: cfg.S3Endpoint, Region: cfg.S3Region,
		AccessKey: cfg.S3AccessKey, SecretKey: cfg.S3SecretKey}, storageBreaker)
	deps := Deps{Config: cfg, Uploads: s3.Bucket(cfg.UploadsBucket), Media: s3.Bucket(cfg.MediaBucket),
		Limiter: ffmpeg.NewLimiter(cfg.FFmpegConcurrency), Log: log}
	spec := d.Spec(deps)
	spec.Ready = func() error {
		if storageBreaker.State() == circuitbreaker.OpenState {
			return breaker.ErrOpen
		}
		return nil
	}
	runner := jobs.NewRunner(spec, pool, ob, deps.Media, log)

	uploaded, err := newConsumer(cfg, d.Name, topic.VideoUploaded, runner.HandleUploaded, log)
	if err != nil {
		return err
	}
	deleted, err := newConsumer(cfg, d.Name+"-cleanup", topic.VideoDeleted, runner.HandleDeleted, log)
	if err != nil {
		return err
	}
	uploaded.PauseWhileOpen(storageBreaker)
	deleted.PauseWhileOpen(storageBreaker)

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	var wg sync.WaitGroup
	wg.Go(func() { ob.Run(ctx) })
	wg.Go(func() { jobs.RunTombstonePurger(ctx, pool, jobs.DefaultPurgeConfig(), log) })
	wg.Go(func() { uploaded.Run(ctx) })
	wg.Go(func() { deleted.Run(ctx) })
	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	}()
	log.Info("started", "deployable", d.Name, "health", listener.Addr().String())

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-serveErr:
		cancel()
	}
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer scancel()
	_ = srv.Shutdown(sctx)
	wg.Wait()
	log.Info("stopped", "deployable", d.Name)
	return runErr
}

func newConsumer(cfg config.Config, group, topicName string, h consumer.Handler, log *slog.Logger) (*consumer.Consumer, error) {
	c := consumer.DefaultConfig(group, topicName)
	c.ClientOptions = []kgo.Opt{kgo.SeedBrokers(cfg.KafkaBrokers...)}
	return consumer.New(c, h, log)
}
