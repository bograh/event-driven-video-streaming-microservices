---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# HTTP responses return after the database commit; outbox rows are published asynchronously

## Context and Problem Statement

ADR-0034 publishes outbox rows right after commit, with a sweeper as backstop. ADR-0034 left open whether the HTTP response waits for the Kafka acknowledgement. Does it?

## Decision Drivers

* Request latency and availability independent of Kafka
* No loss of correctness: the outbox already guarantees delivery after commit
* Bounded resource use when Kafka is slow or down

## Considered Options

* Respond after commit; publish asynchronously
* Wait for the acknowledgement up to a bounded time
* Fail the request if Kafka doesn't acknowledge

## Decision Outcome

Chosen option: "Respond after commit; publish asynchronously".

* An after-commit hook (Spring `TransactionSynchronization.afterCommit`; the Go equivalent runs after `tx.Commit`) hands the newly committed outbox rows to a small bounded executor, which publishes them and marks them sent.
* The request thread never waits for Kafka. If the executor's queue is full or Kafka is unavailable, rows simply wait for the sweeper (ADR-0081).
* Clients must not assume downstream effects have started when they receive a 2xx; that is already true under choreography (ADR-0042).

Open (plans 0b/0c): executor size and queue capacity.

### Consequences

* Good, because a slow or unavailable broker never slows or fails user requests.
* Good, because the outbox's guarantee does the work; no extra coupling to Kafka.
* Bad, because events can be delayed by up to the sweeper's interval plus grace period when the executor is saturated or Kafka is down.
* Neutral, because the outbox backlog becomes the key health metric (ADR-0068).

## Pros and Cons of the Options

### Respond after commit, publish asynchronously

* Good, because latency and availability are independent of Kafka.
* Bad, because the event's publication is not confirmed to the client.

### Bounded wait

* Good, because the event is usually in Kafka before the response.
* Bad, because every request pays Kafka latency and the timeout path is the same as asynchronous.

### Fail if not acknowledged

* Good, because the client knows the event was published.
* Bad, because Kafka joins the write path, defeating the outbox, and the already-committed change would be reported as failed.
