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
| Publish an event | `ob.InTx(ctx, func(ctx, tx *outbox.Tx) error { …tx.Exec state change…; tx.Append(ctx, topic, entityID, msg) })` | ADR-0034, 0082 |
| Immediate publish after commit; sweeper; 3-day purge | `go ob.Run(ctx)` | ADR-0081, 0084 |
| Delete an entity's state-topic record | `tx.AppendTombstone(ctx, stateTopic, entityID)` in the deleting transaction: a nil-value record without `event-type` | ADR-0065 |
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
ob, _ := outbox.New(pool, client, "transcoder", outbox.DefaultConfig(), log)
go ob.Run(ctx)
go inbox.RunPurger(ctx, pool, inbox.DefaultConfig(), log)

cfg := consumer.DefaultConfig("transcoder", "video.video-uploaded.v1")
cfg.ClientOptions = []kgo.Opt{kgo.SeedBrokers(brokers...)}
c, _ := consumer.New(cfg, handle, log)
c.PauseWhileOpen(storageBreaker)
c.Run(ctx) // blocks until ctx is done, then commits and leaves the group
```

A handler parses the Protobuf value itself. A parse error is permanent. A consumer of a compacted state
topic must check `event.IsTombstone(r)` before parsing: a nil value means the entity was deleted, and
`proto.Unmarshal(nil, …)` silently yields an empty message.

```go
func handle(ctx context.Context, r *kgo.Record) error {
	meta, err := event.ParseMetadata(r)
	if err != nil {
		return err // permanent
	}
	if event.IsTombstone(r) {
		return deleteVideo(ctx, string(r.Key)) // the entity was deleted; there is no value to parse
	}
	var msg videov1.VideoUploaded
	if err := proto.Unmarshal(r.Value, &msg); err != nil {
		return err // permanent
	}
	return ob.InTx(ctx, func(ctx context.Context, tx *outbox.Tx) error {
		first, err := inbox.FirstDelivery(ctx, tx, "transcoder", meta.EventID)
		if err != nil || !first {
			return err // a redelivery changes nothing
		}
		return storageBreaker.Run(ctx, func(ctx context.Context) error { … })
	})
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
- **Handlers must honour ctx.** A revoke waits for the current call to return, so a handler that ignores a cancelled ctx delays the rebalance.
- **Circuit breaker:** failsafe-go has no slow-call rate. A success slower than `SlowCall` is counted as a failure instead.
- **Breaker sensitivity:** failsafe-go opens on an absolute 10 failures within the last 20 calls, whereas Resilience4j opens at a 50 % rate once 10 calls have been made. The Go breaker is therefore less sensitive early on.

## Settings (defaults from ADR-0086)

| Config | Defaults |
|---|---|
| `outbox.Config` | sweep 5 s, grace 10 s, batch 100, 4 workers, queue 1,000, ack timeout 35 s, purge hourly (first after 1 min), retention 72 h |
| `inbox.Config` | purge daily (first after 1 min), retention 35 days |
| `consumer.RetryConfig` | 500 ms, ×2, max 10 s, jitter 100 ms, 5 attempts, open-breaker retry 1 s |
| `producer.Config` | delivery timeout 30 s, request timeout 10 s |
| `breaker.Config` | 10 failures in 20 calls, slow call 5 s, open 30 s, 2 of 3 half-open successes |

## Tests

`go test -race ./...` starts Postgres 18 and Kafka 4.4 containers, so it needs Docker. CI runs `go test -race -count=1 -p 1 ./...` because each package starts its own containers.
