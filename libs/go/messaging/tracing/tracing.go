// Package tracing carries W3C trace context through outbox rows and record headers (ADR-0068).
// It uses the global OpenTelemetry propagator, resolved on every call, so a service that sets up the
// SDK after building the library's components is not missed (ADR-0088). Services must install a
// propagator, for example otel.SetTextMapPropagator(propagation.TraceContext{}).
package tracing

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Capture returns the traceparent and tracestate of the span in ctx, or empty strings without one.
func Capture(ctx context.Context) (traceparent, tracestate string) {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent"), carrier.Get("tracestate")
}

// Extract returns ctx carrying the remote span context from the record's headers, if any.
func Extract(ctx context.Context, r *kgo.Record) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range r.Headers {
		carrier.Set(h.Key, string(h.Value))
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
