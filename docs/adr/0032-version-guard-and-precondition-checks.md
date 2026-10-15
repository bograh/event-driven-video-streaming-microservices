---
status: accepted
date: 2026-10-15
decision-makers: Bernard Ograh
---

# Consumers check entity versions and business preconditions before processing an event

## Context and Problem Statement

With one topic per event type (ADR-0031), consumers can receive different event types about the same entity in any order. For example, `UserEmailChanged` can arrive before `UserRegistered` and leave Notification with a stale email address, or `VideoDeleted` can arrive before `VideoUploaded` and lead Media Processing to transcode a deleted video. Every consumer must check, before processing an event, whether it should be applied.

## Decision Drivers

* Correct read models and workflows despite out-of-order delivery
* No wasted work (e.g. transcoding deleted videos)
* Avoid extra retry infrastructure just for ordering
* Business rules must still be enforced
* Learning value

## Considered Options

* Version guard and tombstones
* Precondition check, with park and retry
* Both: version guard for state, and precondition checks for business rules

## Decision Outcome

Chosen option: "Both", with these checks:

1. **Version guard**
   * The service that owns an entity keeps a per-entity version in its database. The version goes up by one on every change, and every event about the entity carries it.
   * Events carry the entity's full state (ADR-0026), so the newest event is always correct to apply on its own.
   * A consumer applies an event only if its version is higher than the version it has stored, and ignores older events.
   * The check and the write are one atomic step in the database (a conditional update or upsert, e.g. `WHERE version < :incoming`). Separate check-then-write steps would race, because different event types are consumed independently.
2. **Tombstones**
   * Deletes mark the consumer's record as deleted, keeping the version, instead of removing it. Late events for a deleted entity are then recognised as stale.
   * Consumers that don't otherwise keep the entity (e.g. Media Processing) still store the version and a tombstone for it.
3. **Precondition checks**
   * Where a business rule applies (e.g. "only comment on a published video"), the consumer also checks the rule against its current state.
   * An event that fails a precondition is rejected rather than parked for a later retry: it is not applied, and it is logged and counted in metrics.

Versions are only comparable within one producer's entity. Ordering between events from different producers about the same entity (e.g. Video's `VideoDeleted` and Media Processing's `TranscodingCompleted`) is a workflow concern, handled when the event flows are designed.

The following are separate decisions: the tombstone retention period, the exact precondition rules per consumer, duplicate handling (idempotency) and offset commits, and retries and dead-letter topics for failures.

### Consequences

* Good, because stale events can't overwrite newer state, and deleted entities can't come back
* Good, because the version guard needs no retry or delay infrastructure, since stale events are simply ignored
* Good, because business rules are enforced explicitly
* Good, because the version guard also makes reapplying the same state-carrying event harmless
* Bad, because every producer must keep and increment per-entity versions, and every consumer must store versions and tombstones
* Bad, because tombstones pile up and need a retention policy
* Bad, because rejected events are dropped, so a precondition rule that is too strict loses events, and rules must be designed with that in mind
* Neutral, because consumers become stateful about every entity whose events they process

## Pros and Cons of the Options

### Version guard and tombstones only

* Good, because it covers all the out-of-order failures with no retry infrastructure
* Bad, because business rules aren't explicitly enforced

### Precondition check, with park and retry

* Good, because less is stored per event
* Bad, because it needs delayed-retry topics, delays processing, can't tell "not yet arrived" from "never coming", and still lets an early delete trigger wasted work
