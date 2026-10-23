---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Outbox sweepers claim rows with `FOR UPDATE SKIP LOCKED`

## Context and Problem Statement

ADR-0034 publishes each event right after commit, with a sweeper in every instance as a backstop for unsent rows. With several instances, sweepers can publish the same row concurrently. Consumers tolerate duplicates (ADR-0032, ADR-0035), but concurrent sweeping is wasteful and noisy. How do sweepers on several instances avoid publishing the same rows?

## Decision Drivers

* Every instance helps drain a backlog
* No leader election or extra infrastructure
* A crashed instance must not leave rows stuck
* Keep the outbox schema simple

## Considered Options

* `SELECT … FOR UPDATE SKIP LOCKED`
* A Postgres advisory lock electing one sweeper per service
* A lease column (`claimed_by`, `claimed_until`)
* No coordination

## Decision Outcome

Chosen option: "`SELECT … FOR UPDATE SKIP LOCKED`", the recommendation accepted by the decision-maker.

* Each sweep runs a short transaction: select a small batch of unsent rows older than the grace period, ordered by creation time, `FOR UPDATE SKIP LOCKED`; publish them; wait for the acknowledgements; mark them sent; commit.
* Rows locked by another instance (or by an in-flight immediate publish that also locks its row) are skipped.
* Producer timeouts bound how long the transaction stays open; a failed publish rolls back the batch's "sent" marks, leaving the rows for the next sweep.
* A crash releases the locks automatically.

Open (plan 0b): the sweep interval, grace period, batch size and timeouts, and whether the immediate publish also takes the row lock.

### Consequences

* Good, because sweeping scales across instances with no coordination service.
* Good, because crashes need no cleanup.
* Bad, because a transaction stays open while Kafka acknowledges a batch; batch size and timeouts must keep it short.
* Neutral, because duplicates are reduced, not eliminated (e.g. a crash after Kafka acknowledged but before commit); consumers stay idempotent.

## Pros and Cons of the Options

### `SKIP LOCKED`

* Good, because it's the standard Postgres work-queue pattern and parallel.
* Bad, because the transaction spans the Kafka acknowledgement.

### Advisory lock

* Good, because it's simple with no row locks.
* Bad, because backlogs drain through one instance, and a stuck holder blocks sweeping.

### Lease column

* Good, because there are no long transactions.
* Bad, because it needs more schema and lease-expiry logic, rebuilding what `SKIP LOCKED` provides.

### No coordination

* Good, because it's the simplest.
* Bad, because every backlog produces duplicates and noisy metrics.
