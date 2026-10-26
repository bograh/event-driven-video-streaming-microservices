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

// IsTombstone reports whether r is a tombstone: a record with a nil value, which on a compacted state
// topic means the entity was deleted (ADR-0065). Check it before parsing the value, because
// proto.Unmarshal(nil, ...) silently yields an empty message.
func IsTombstone(r *kgo.Record) bool { return r.Value == nil }
