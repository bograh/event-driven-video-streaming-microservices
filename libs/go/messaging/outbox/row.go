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
