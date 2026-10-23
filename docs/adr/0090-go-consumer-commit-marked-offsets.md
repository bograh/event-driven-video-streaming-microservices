---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Go consumers mark records after processing and auto-commit the marks

## Context and Problem Statement

With a goroutine per partition (ADR-0089), the Go library must decide when offsets are committed. Consumers are at-least-once and rely on idempotency (ADR-0032, ADR-0035). When does a Go consumer commit?

## Decision Drivers

* At-least-once: never commit a record that hasn't been handled
* Little redelivery after a rebalance or crash
* No commit round trip per record

## Considered Options

* Mark after processing, and auto-commit the marks
* A synchronous commit after each poll batch
* Plain auto-commit

## Decision Outcome

Chosen option: "Mark after processing, and auto-commit the marks". Bernard accepted the recommendation.

* The client uses `AutoCommitMarks` and `BlockRebalanceOnPoll`.
* A record is marked once it is handled, skipped as a duplicate, or published to its DLT.
* franz-go commits marked offsets periodically. The revoke callback commits them synchronously after the partition goroutines drain, and then calls `AllowRebalance`.
* Total blocking retry time must stay well below the group's rebalance timeout. With the ADR-0086 defaults it is about 20s, against the 60s timeout.

### Consequences

* Good, because it is at-least-once and matches Spring Kafka's default behaviour.
* Good, because a clean rebalance redelivers nothing.
* Bad, because a crash redelivers records handled since the last periodic commit, which the inbox and version guards absorb.

## Pros and Cons of the Options

### Synchronous commit per batch

* Good, because it is easy to reason about.
* Bad, because it adds a round trip per batch and redelivers the whole batch after a failure mid-batch.

### Plain auto-commit

* Bad, because it commits polled records that haven't been processed, so a crash can lose them.
