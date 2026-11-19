---
status: accepted (reacting-consumer start offset superseded by ADR-0125; deletion in copies detailed by ADR-0127)
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Compacted state topics per entity let new or rebuilt consumers bootstrap

## Context and Problem Statement

Services keep copies of videos and users built from events (ADR-0060, ADR-0064). A consumer deployed later, or one whose database is rebuilt, needs every existing entity, not just future changes. With time-limited retention on event topics, old events are gone. How do new or rebuilt consumers get entities that already exist?

## Decision Drivers

* Services can be deployed or rebuilt at any time without data loss
* Event topics shouldn't need infinite retention (storage, personal data of deleted users)
* Reuse the version guard (ADR-0032) for correctness
* Learning value: log compaction and tombstones

## Considered Options

* A compacted state topic per entity alongside the event topics
* Infinite retention on event topics
* Time-limited retention plus an on-demand republish
* Time-limited retention and no bootstrap

## Decision Outcome

Chosen option: "A compacted state topic per entity alongside the event topics".

* Video and Identity each also publish the latest full state of their entity to a compacted topic: `video.video-state.v1` and `identity.user-state.v1`, keyed by entity ID, `cleanup.policy=compact`.
* Every change writes both the event record and the state record through the outbox (ADR-0034), in the same transaction as the change.
* A deletion writes a null-value tombstone to the state topic, so compaction eventually removes the entity's data. Consumers must treat a null value as a deletion.
* **Two uses, two kinds of topic:**
  * **Keeping a copy** (e.g. Engagement's videos and users, Notification's owners and emails): the consumer reads the state topic from the beginning and keeps following it. The version guard makes duplicates and overlaps harmless.
  * **Reacting to a fact** (e.g. sending a "video ready" email): the consumer uses the event topics. A newly deployed reacting consumer starts from the latest offset, so it doesn't react to old facts (e.g. send old emails).
* Event topics can therefore have time-limited retention; the specific retention values are a separate decision.

Open: the tombstone retention (`delete.retention.ms`) and compaction settings; whether Engagement or other services need state topics for their own entities later.

### Consequences

* Good, because any consumer can bootstrap or rebuild at any time.
* Good, because compaction bounds storage and eventually removes deleted users' data from the state topic.
* Good, because the version guard already makes the overlap between state and events correct.
* Bad, because every change writes two outbox records and there is one more topic per entity type.
* Bad, because a consumer that starts after a tombstone has been compacted away never sees that deletion. That's harmless (it never sees the entity either), but it must not assume it will see every deletion.
* Neutral, because consumers must choose deliberately between state topics (copies) and event topics (reactions), and their start offsets.

## Pros and Cons of the Options

### Compacted state topics

* Good, because it's the canonical Kafka bootstrap pattern and teaches compaction.
* Bad, because it doubles the outbox writes.

### Infinite retention

* Good, because it's the simplest and keeps full history.
* Bad, because storage grows forever, rebuilds replay everything, and deleted users' data stays forever.

### On-demand republish

* Good, because it's simple and works as an occasional tool.
* Bad, because every existing consumer receives the republished events, and Operations needs a command path into business services.

### No bootstrap

* Good, because there's nothing to build.
* Bad, because late or rebuilt services lose data.
