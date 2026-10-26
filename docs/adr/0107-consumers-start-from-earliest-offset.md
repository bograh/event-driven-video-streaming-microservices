---
status: accepted
date: 2026-10-26
decision-makers: Bernard Ograh
---

# Consumer groups with no committed offset start from the earliest offset

## Context and Problem Statement

When a consumer group has no committed offset for a partition, Kafka applies `auto.offset.reset`. This happens when a group is new, or when its offsets have expired. What should every consumer group, in Java and in Go, do in that case?

## Decision Drivers

* No event is silently skipped. For example, results published while Video is being deployed for the first time must still be read.
* Reprocessing is already safe, because of the inbox (ADR-0035), the version guard (ADR-0034) and the state preconditions (ADR-0042).
* Local development and tests work without manual steps.

## Considered Options

* `earliest`
* `latest`
* `none`

## Decision Outcome

Chosen option: "`earliest`". Bernard accepted the recommendation.

Every consumer group sets `auto.offset.reset=earliest`. Spring services set `spring.kafka.consumer.auto-offset-reset: earliest`, and Go consumers keep franz-go's default, which already starts at the earliest offset (the Go library README documents this). Neither may override it.

### Consequences

* Good, because a new or expired group reads everything that is still retained, and loses nothing
* Good, because it needs no operator action, locally or in CI
* Bad, because a new group reprocesses up to the full retention (7 days for event topics). That costs work, and the idempotency mechanisms keep it correct.

## Other options

* **`latest`:** a new group starts at the end of the topic, so it starts quickly but silently skips events published before it joined.
* **`none`:** the consumer fails at startup until an operator sets its offsets. This is the safest choice, but awkward for dev and tests.
