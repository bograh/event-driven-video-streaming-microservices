---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Analytics stores view counts in its own PostgreSQL database

## Context and Problem Statement

Analytics (Go) consumes `VideoViewed` events and produces view counts. We need to decide where the counts are stored.

## Considered Options

* PostgreSQL (`analytics` logical database, per ADR-0022)
* Redis 8 counters
* Columnar / time-series store (ClickHouse, TimescaleDB)
* Kafka as the store (stateful stream processing with changelog topics)

## Decision Outcome

Chosen option: "PostgreSQL", in an `analytics` logical database on the shared server (ADR-0022). The consumer aggregates events in memory over short windows and writes batched upserts (e.g. `views = views + n`).

The following are separate decisions: which aggregates are kept (totals, per day, etc.), how double counting is prevented when events are redelivered (this depends on the delivery and idempotency strategy), and how counts reach other services.

### Consequences

* Good, because nothing new is added to the stack, and counts are durable and queryable with SQL
* Good, because batching and upsert patterns can be learned against a familiar store
* Bad, because counts are lost from the in-memory window if the consumer crashes before committing. How Kafka offsets are committed relative to the database write is a separate decision.
* Bad, because PostgreSQL is not designed for very high event volume, though that is irrelevant at learning scale

## Pros and Cons of the Options

### Redis 8

* Good, because it is very fast with simple counters
* Bad, because durability depends on persistence settings, and it mixes analytics data with gateway sessions

### ClickHouse / TimescaleDB

* Good, because it is the real-world analytics approach, with flexible query-time aggregation
* Bad, because it is another engine to learn and run

### Kafka as the store

* Good, because it is the most Kafka-native option
* Bad, because the learning curve is steep and Go stream-processing libraries are immature
