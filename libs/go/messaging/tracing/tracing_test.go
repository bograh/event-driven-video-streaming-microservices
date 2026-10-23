package tracing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func useTraceContext(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
}

func TestCaptureAndExtract(t *testing.T) {
	useTraceContext(t)
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled}))

	traceparent, tracestate := Capture(ctx)
	require.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", traceparent)
	require.Empty(t, tracestate)

	r := &kgo.Record{Headers: []kgo.RecordHeader{{Key: "traceparent", Value: []byte(traceparent)}}}
	got := trace.SpanContextFromContext(Extract(context.Background(), r))
	require.Equal(t, traceID, got.TraceID())
	require.Equal(t, spanID, got.SpanID())
	require.True(t, got.IsRemote())
}

func TestCaptureWithoutASpanIsEmpty(t *testing.T) {
	useTraceContext(t)
	traceparent, tracestate := Capture(context.Background())
	require.Empty(t, traceparent)
	require.Empty(t, tracestate)
}
