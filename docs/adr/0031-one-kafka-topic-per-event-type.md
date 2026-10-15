---
status: accepted
date: 2026-10-15
decision-makers: Bernard Ograh
---

# One Kafka topic per event type

## Context and Problem Statement

Services communicate asynchronously through Kafka (ADR-0005, ADR-0026), with Protobuf payloads (ADR-0010). We need to decide how events are grouped into topics. Kafka only guarantees order within one partition of one topic, so this choice decides whether consumers can rely on Kafka for the order of different event types about the same entity (for example `UserRegistered` then `UserEmailChanged`, or `VideoUploaded` then `VideoDeleted`).

## Decision Drivers

* Correctness when related events are processed out of order
* Consumers subscribe only to the events they need
* Simple mapping between topics and Protobuf message types
* Per-event-type configuration and observability (retention, lag, throughput)
* Learning value

## Considered Options

* One topic per entity, with several event types (e.g. `video.events`)
* One topic per event type (e.g. `video.uploaded`, `video.deleted`)
* One topic per producing service
* Hybrid: per entity by default, separate topics for high-volume streams that don't need ordering with anything else

## Decision Outcome

Chosen option: "One topic per event type". Each topic carries exactly one Protobuf message type, so the topic identifies the type and no type header or envelope is needed.

Kafka gives no ordering across event types, so consumers must handle out-of-order events themselves. How they do it is decided in ADR-0032.

The following are separate decisions: the topic naming convention, partition keys, partition counts, retention, and replication settings.

### Consequences

* Good, because consumers subscribe only to what they need and never read and skip unrelated events
* Good, because each topic maps to one Protobuf message type, which keeps schemas and `buf breaking` checks simple (ADR-0011)
* Good, because retention, lag and throughput can be set and watched per event type
* Good, because topics follow the domain, so splitting or merging services later doesn't change them
* Bad, because order between different event types for the same entity is not guaranteed, so every consumer must guard against stale and early events (ADR-0032)
* Bad, because there are more topics to create and manage

## Pros and Cons of the Options

### One topic per entity

* Good, because order across event types for one entity is built in (with the entity ID as key)
* Bad, because messages need a type identifier, consumers read and skip events they don't need, and configuration is shared by all types on the topic

### One topic per producing service

* Good, because there are the fewest topics, and order per service is built in
* Bad, because topics follow deployment boundaries, consumers receive everything a service emits, and splitting a service means migrating topics

### Hybrid

* Good, because it keeps ordering where it matters and isolates high-volume streams
* Bad, because there are two conventions to follow, and each exception must be justified
