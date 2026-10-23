---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Producers are idempotent with `acks=all`; no Kafka transactions

## Context and Problem Statement

ADR-0034 left the producer settings open. Events drive the workflow, so they must not be lost, and per-partition order should hold. Duplicates are tolerated by consumers (ADR-0035) but should not be created needlessly. What delivery guarantees do producers use?

## Decision Drivers

* No lost events once acknowledged
* No duplicates from the producer's own retries; per-partition order preserved
* Same behaviour in Spring Kafka (ADR-0080) and franz-go (ADR-0037)
* Avoid machinery the outbox already makes unnecessary

## Considered Options

* Idempotent producer with `acks=all`
* The same plus Kafka transactions (exactly-once)
* `acks=1` without idempotence

## Decision Outcome

Chosen option: "Idempotent producer with `acks=all`".

| Setting | Value |
|---|---|
| `enable.idempotence` | `true` |
| `acks` | `all` |
| `max.in.flight.requests.per.connection` | ≤ 5 |
| Retries | bounded by `delivery.timeout.ms` (≈ 30 s), not by a retry count |
| `compression.type` | `zstd` |
| Partitioner | murmur2 on the key (ADR-0033; franz-go `StickyKeyPartitioner(nil)`) |

* No Kafka transactions: the database ↔ Kafka boundary is handled by the outbox, so transactions would add coordinators and fencing for little gain.
* Locally (one broker) `acks=all` means one replica; in AWS it is paired with replication factor 3 and `min.insync.replicas=2` (phase 7).
* Producer timeouts also bound the sweeper's transaction (ADR-0081).

### Consequences

* Good, because acknowledged events survive broker failures (in a replicated cluster).
* Good, because producer retries never duplicate or reorder records within a partition.
* Bad, because `acks=all` adds latency per batch (irrelevant to request latency, ADR-0082).
* Neutral, because duplicates from outbox republishes remain and are handled by consumers.

## Pros and Cons of the Options

### Idempotent, `acks=all`

* Good, because it's durable, ordered and the modern default in both clients.
* Bad, because it's slightly slower per batch.

### Plus transactions

* Good, because it teaches exactly-once semantics.
* Bad, because it doesn't cross the database boundary and adds complexity for little benefit here.

### `acks=1`, no idempotence

* Good, because it's fastest.
* Bad, because events can be lost and retries create duplicates.
