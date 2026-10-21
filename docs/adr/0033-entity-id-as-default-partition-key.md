---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Entity ID is the default Kafka partition key

## Context and Problem Statement

Each event type has its own topic (ADR-0031), and consumers guard against stale and early events (ADR-0032). We need to decide which key producers use, since the key decides the partition, and so which consumer instance receives an event. This affects order within a topic and where per-entity state accumulates, especially for Analytics' in-memory windowed aggregation (ADR-0023).

## Decision Drivers

* Order of same-type events for one entity
* Keep the version guard as a safety net rather than a routine path
* Analytics: avoid row-lock contention and keep failure recovery per partition simple
* A consistent default, so each new topic doesn't need its own decision
* Load spread (hot partitions)

## Considered Options

* Entity ID by default, with ADR-justified exceptions
* No key (spread evenly by the client)
* Decide per topic, with no default

## Decision Outcome

Chosen option: "Entity ID by default, with ADR-justified exceptions". Producers key each event by the ID of the entity it describes (e.g. `videoId`, `userId`). Any topic that uses a different key, or no key, needs its own ADR.

Every producer, in Java or Go, must map keys to partitions with Kafka's default murmur2 hash, so that the same key reaches the same partition whichever language produces it. This is a requirement when choosing the Go Kafka client.

Analytics still writes counts additively (`count = count + n`), because each instance only holds the views it saw since its last flush.

The following are separate decisions: partition counts per topic, which should be set up front because changing them reassigns keys to partitions, and the offset-commit strategy.

### Consequences

* Good, because same-type events for one entity are processed in order, one at a time, so the version guard rarely has to discard anything
* Good, because only one Analytics instance writes a given video's row at a time, which avoids lock contention and keeps recovery per partition
* Good, because one rule covers every topic, and exceptions are documented
* Bad, because a very popular entity's events all go to one partition (a hot partition); unlikely at learning scale
* Bad, because adding partitions to a topic later moves keys to different partitions, briefly splitting an entity's events across two partitions
* Bad, because the Go client choice is constrained to murmur2-compatible partitioning

## Pros and Cons of the Options

### No key

* Good, because load is spread evenly, with no hot partitions
* Bad, because same-type events for one entity are processed in parallel, so the version guard discards events routinely, and Analytics instances contend on the same rows

### Decide per topic

* Good, because it is flexible
* Bad, because there's no consistent rule, and each topic needs its own reasoning
