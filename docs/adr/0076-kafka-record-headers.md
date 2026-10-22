---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Kafka record headers carry event metadata; the value is the bare Protobuf message

## Context and Problem Statement

ADR-0011 left open how a record's message type is identified. Every event needs a unique event ID (ADR-0035), and trace context must travel with records (ADR-0068). Where does event metadata go?

## Decision Drivers

* Self-describing records for tools (Kafbat UI, the replay CLI)
* Event ID and trace context available without decoding the payload
* Keep the Protobuf messages focused on business data

## Considered Options

* Metadata in record headers; value is the bare Protobuf message
* An envelope message (e.g. CloudEvents-style) wrapping the payload

## Decision Outcome

Chosen option: "Metadata in record headers".

| Header | Content |
|---|---|
| `event-id` | UUID, assigned when the outbox row is written; kept on republish and replay |
| `event-type` | The Protobuf full message name |
| `occurred-at` | When the change happened (ISO-8601 UTC) |
| `producer` | The producing service (deployable) name |
| `traceparent`, `tracestate` | W3C trace context |

The record value is the bare Protobuf message; with one event type per topic (ADR-0031), the topic also identifies the type. DLT and redrive records add their own headers (ADR-0036, ADR-0056). The plumbing libraries (ADR-0073) set and read these headers.

### Consequences

* Good, because tools and plumbing can read metadata without decoding the payload.
* Good, because messages contain only business data.
* Bad, because headers aren't covered by `buf breaking`; the libraries own their format.

## Pros and Cons of the Options

### Record headers

* Good, because metadata is readable without decoding and messages stay clean.
* Bad, because header format isn't schema-checked.

### Envelope message

* Good, because metadata is schema-checked.
* Bad, because every consumer decodes two layers, and tools must understand the envelope.
