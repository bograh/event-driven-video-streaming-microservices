---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Observability: OpenTelemetry everywhere, Grafana LGTM stack locally

## Context and Problem Statement

A single upload flows through several services and Kafka hops (Video → Kafka → transcoder/thumbnailer → Kafka → Video → Kafka → Notification and others), with the outbox in between (ADR-0034, ADR-0042). Debugging requires following one request or event across all of them. What is the observability stack?

## Decision Drivers

* Follow one upload end to end across HTTP, the outbox and Kafka
* Correlate logs, metrics and traces in one place
* Vendor-neutral instrumentation that works locally and in AWS
* Same approach in Java and Go

## Considered Options

* OpenTelemetry everywhere, with the Grafana LGTM stack locally
* Metrics and logs only (Prometheus, Grafana, Loki), no tracing
* Jaeger plus Prometheus as separate tools
* Defer observability to a later phase

## Decision Outcome

Chosen option: "OpenTelemetry everywhere, with the Grafana LGTM stack locally", the recommendation accepted by the decision-maker.

* **Instrumentation:** Spring services use Spring Boot's Micrometer/OpenTelemetry support (or the OTel Java agent; an implementation detail); Go services use the OTel Go SDK. All export via OTLP.
* **Trace propagation through Kafka:** W3C trace context travels in Kafka record headers, so one trace spans HTTP → database → outbox → Kafka → consumer → Kafka.
* **Through the outbox:** the trace context is stored in the outbox row when it is written and restored by the relay or sweeper when publishing (ADR-0034), so the trace isn't broken by asynchronous publishing.
* **Logs:** structured JSON, including trace ID, span ID and event ID.
* **Metrics:** service and JVM/Go runtime metrics plus Kafka consumer lag per consumer group, outbox backlog, DLT counts and circuit-breaker states.
* **Locally:** the `grafana/otel-lgtm` all-in-one container (OTel Collector, Tempo, Loki, Prometheus/Mimir, Grafana).
* **AWS:** the exporter target is decided in the AWS phase (e.g. CloudWatch/X-Ray or managed Grafana); no code changes are expected.

Open: sampling strategy; dashboards and alerts; how consumer lag is measured (exporter or Operations, ADR-0057).

### Justification

Choreography makes end-to-end flows invisible without tracing. Following one upload across services in one trace view is the most valuable debugging tool for this architecture, and adding trace context to the outbox from the start avoids a schema change later.

### Consequences

* Good, because one trace shows a whole event flow, including asynchronous hops.
* Good, because logs, metrics and traces are correlated in one UI.
* Good, because OTel is vendor-neutral.
* Bad, because trace propagation through the outbox and Kafka headers needs care in both languages.
* Bad, because the LGTM container adds memory use to the local stack.
* Neutral, because the outbox schema gains a trace-context column.

## Pros and Cons of the Options

### OpenTelemetry with Grafana LGTM

* Good, because it gives end-to-end traces and correlation and is vendor-neutral.
* Bad, because propagation through the outbox needs work.

### Metrics and logs only

* Good, because it's simpler.
* Bad, because following an upload means grepping logs by event ID across services.

### Jaeger plus Prometheus

* Good, because each is a classic best-of-breed tool.
* Bad, because there are more containers and no single correlation point.

### Defer

* Good, because early phases go faster.
* Bad, because the first event flows are debugged blind, and the outbox schema changes later.
