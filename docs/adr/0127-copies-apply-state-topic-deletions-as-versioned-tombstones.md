---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Copies apply a state-topic deletion as a tombstone that keeps the last version and drops personal data

## Context and Problem Statement

Services keep copies of users and videos built from the compacted state topics (ADR-0065). A deletion there is a null value, which carries no version. ADR-0032 says deletes leave a tombstone that keeps the version, so late events are recognised as stale. If a copy simply removed the row, an older state record republished by the outbox, or a replayed record (ADR-0056), would bring the entity back. How do copies apply deletions?

## Considered Options

* A null on the state topic marks the row deleted and keeps its last stored version
* Also consume the `*-deleted` event, which carries the final version, to write the tombstone
* Hard delete the row on a null

## Decision Outcome

Chosen option: "A null marks the row deleted and keeps its last stored version". Bernard accepted the recommendation.

* Copies are fed only by the state topic, so every change to one entity arrives in order on one partition.
* On a null, the consumer marks the row deleted, clears its personal fields (for a user: email, display name), and keeps the ID and the last version it stored.
* Any later record for that ID is ignored: a state record, whatever its version, and a reaction event that refers to the deleted entity, which fails its precondition (ADR-0032).
* Tombstones are purged after 35 days, longer than dead-letter retention (30 days), the same rule as ADR-0085.
* If the consumer has no row for the ID when the null arrives, it writes a tombstone with no version, which also blocks later records.

### Consequences

* Good, because erased data can't come back through republishes or replays within the retention windows
* Good, because one topic per entity keeps ordering simple
* Bad, because every copy-keeping table needs a deleted flag, and a purge job
* Neutral, because a deleted entity can never be re-created under the same ID, which is already true (IDs are UUIDs)

## Pros and Cons of the Options

### State null, keep last version

* Good, because it follows ADR-0032 using only the state topic
* Bad, because the stored version, not the deletion's own version, is what is kept

### Also consume the deleted event

* Good, because the tombstone carries the producer's final version
* Bad, because the copy reads two topics for one entity and needs rules for their relative order

### Hard delete

* Good, because it is the simplest
* Bad, because a late or replayed record can't be told apart from a new entity, and recreates erased data
