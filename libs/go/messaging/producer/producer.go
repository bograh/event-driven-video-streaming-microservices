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
// TLS, SASL, client ID) alongside them. In-flight requests per broker are not set: franz-go rejects the
// option when idempotency is on and already allows 5 then (ADR-0083).
func Options(cfg Config) []kgo.Opt {
	return []kgo.Opt{
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProduceRequestTimeout(cfg.RequestTimeout),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	}
}
