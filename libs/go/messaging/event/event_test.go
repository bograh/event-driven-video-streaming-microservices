package event

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func record(headers ...string) *kgo.Record {
	r := &kgo.Record{Topic: "orders.v1"}
	for i := 0; i < len(headers); i += 2 {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: headers[i], Value: []byte(headers[i+1])})
	}
	return r
}

func TestHeaderReturnsTheLastOccurrence(t *testing.T) {
	v, ok := Header(record("a", "1", "a", "2"), "a")
	require.True(t, ok)
	require.Equal(t, "2", v)
	_, ok = Header(record(), "a")
	require.False(t, ok)
}

func TestParseMetadata(t *testing.T) {
	id := uuid.New()
	m, err := ParseMetadata(record(
		HeaderEventID, id.String(), HeaderEventType, "orders.v1.OrderPlaced",
		HeaderOccurredAt, "2026-10-23T09:00:00.123456Z", HeaderProducer, "orders"))
	require.NoError(t, err)
	require.Equal(t, id, m.EventID)
	require.Equal(t, "orders.v1.OrderPlaced", m.EventType)
	require.True(t, m.OccurredAt.Equal(time.Date(2026, 10, 23, 9, 0, 0, 123456000, time.UTC)))
	require.Equal(t, "orders", m.Producer)

	// Java's Instant.toString() omits a zero fraction.
	m, err = ParseMetadata(record(
		HeaderEventID, id.String(), HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.NoError(t, err)
	require.True(t, m.OccurredAt.Equal(time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)))
}

func TestMissingOrMalformedMetadataIsPermanent(t *testing.T) {
	_, err := ParseMetadata(record(HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))
	require.ErrorContains(t, err, `missing header "event-id"`)

	_, err = ParseMetadata(record(
		HeaderEventID, "not-a-uuid", HeaderEventType, "t", HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))

	_, err = ParseMetadata(record(
		HeaderEventID, uuid.NewString(), HeaderEventType, "t", HeaderOccurredAt, "yesterday", HeaderProducer, "p"))
	require.True(t, IsPermanent(err))
}

func TestPermanentClassification(t *testing.T) {
	base := errors.New("bad payload")
	require.True(t, IsPermanent(Permanent(base)))
	require.True(t, IsPermanent(fmt.Errorf("handling: %w", Permanent(base))))
	require.ErrorIs(t, Permanent(base), base)
	require.False(t, IsPermanent(base))
	require.False(t, IsPermanent(nil))
	require.Nil(t, Permanent(nil))

	err := proto.Unmarshal([]byte{0xff}, &wrapperspb.StringValue{})
	require.Error(t, err)
	require.True(t, IsPermanent(err), "a Protobuf parse error is permanent")

	require.Same(t, base, Cause(Permanent(base)))
	require.Same(t, base, Cause(base))
}

func TestANilValueRecordMayOmitEventType(t *testing.T) {
	r := record(HeaderEventID, uuid.NewString(), HeaderOccurredAt, "2026-10-23T09:00:00Z", HeaderProducer, "video")
	r.Value = nil
	m, err := ParseMetadata(r)
	require.NoError(t, err)
	require.Empty(t, m.EventType)

	r.Value = []byte{1}
	_, err = ParseMetadata(r)
	require.True(t, IsPermanent(err), "a record with a value still needs event-type")
}

func TestIsTombstoneIsTrueOnlyForANilValue(t *testing.T) {
	require.True(t, IsTombstone(&kgo.Record{Value: nil}))
	require.False(t, IsTombstone(&kgo.Record{Value: []byte{}}))
	require.False(t, IsTombstone(&kgo.Record{Value: []byte{1}}))
}
