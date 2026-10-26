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

// ParseMetadata reads the event headers. Missing or malformed headers are permanent failures, except
// that a tombstone (a record with a nil value, ADR-0065) may omit event-type, which is then empty.
func ParseMetadata(r *kgo.Record) (Metadata, error) {
	var values [4]string
	for i, name := range []string{HeaderEventID, HeaderEventType, HeaderOccurredAt, HeaderProducer} {
		v, ok := Header(r, name)
		if !ok && !(name == HeaderEventType && r.Value == nil) {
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
