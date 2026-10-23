---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# The Go messaging library implements the same outbox and inbox as the Java library

## Context and Problem Statement

The outbox (ADR-0034, ADR-0081–0084), the inbox (ADR-0085), the timings (ADR-0086) and the hardening (ADR-0088) were decided while building the Java library. Media Processing and Notification also publish events from their own databases. Does the Go library implement the same design?

## Decision Drivers

* No lost events between a database commit and the Kafka send
* The two languages behave the same, so services are interchangeable to consumers
* One schema to understand

## Considered Options

* The same tables and behaviour
* Inbox only, with Go services publishing directly after commit

## Decision Outcome

Chosen option: "The same tables and behaviour". Bernard accepted the recommendation.

* The Go library implements:
  * the same `outbox_events` and `processed_events` schema;
  * after-commit asynchronous dispatch with a bounded queue;
  * the `SKIP LOCKED` sweeper with its grace period;
  * the retention purges, with a 1-minute initial delay;
  * an idempotent `acks=all` producer whose blocking is bounded;
  * stopping a batch at the first failure;
  * the ADR-0086 default timings.
* `Append` takes the caller's `pgx.Tx`. The caller hands the appended rows to the dispatcher after its commit succeeds. Go has no transaction synchronizations.

### Consequences

* Good, because both libraries give the same guarantees and the same tables.
* Bad, because the design is implemented twice and must be kept in step.
* Neutral, because the after-commit hook is explicit in Go rather than automatic as in Spring.

## Pros and Cons of the Options

### Inbox only, with direct publishing

* Good, because it is less code.
* Bad, because an event is lost if the process dies between the commit and the send.
