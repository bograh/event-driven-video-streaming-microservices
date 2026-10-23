---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Go consumers process each assigned partition in its own goroutine

## Context and Problem Statement

franz-go (ADR-0037) is a bare client: unlike Spring Kafka (ADR-0080), it leaves the processing model to the application. The Go messaging library (ADR-0073) must run consumers with in-order processing per key (ADR-0033), blocking retries (ADR-0036, ADR-0086), DLT publishing (ADR-0055) and pausing while a circuit breaker is open. How does a Go consumer process polled records?

## Decision Drivers

* Order is kept within a partition
* A retrying or paused partition must not stall the others
* Offset commits stay simple
* Follow franz-go's documented patterns

## Considered Options

* One goroutine per assigned partition
* A single poll loop
* A worker pool keyed by record key

## Decision Outcome

Chosen option: "One goroutine per assigned partition". Bernard accepted the recommendation.

* The poll loop hands each partition's records to that partition's goroutine.
* A goroutine is started when a partition is assigned. When the partition is revoked or lost, the goroutine is stopped and drained before the revocation completes.
* Retries block only the partition being retried. While a circuit breaker is open, the library pauses fetching for the partitions it guards (`PauseFetchPartitions`) and resumes them when the breaker goes half-open or closed. The record that failed is kept in the goroutine and retried after the resume.

### Consequences

* Good, because partitions progress independently and order within a key is kept.
* Good, because pausing per partition maps directly onto franz-go.
* Bad, because rebalances must start and stop goroutines carefully, including draining them on revoke.
* Neutral, because parallelism is capped by the number of assigned partitions (3 by default, ADR-0078).

## Pros and Cons of the Options

### Single poll loop

* Good, because it is simplest and matches a Spring container with concurrency 1.
* Bad, because one retrying record blocks every partition.

### Worker pool keyed by record key

* Good, because it gives the most parallelism.
* Bad, because commits need gap tracking, since a later offset can finish before an earlier one.
