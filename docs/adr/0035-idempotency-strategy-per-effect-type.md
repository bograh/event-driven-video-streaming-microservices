---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Consumer idempotency: a strategy per type of effect, with a unique ID on every event

## Context and Problem Statement

Events can be delivered more than once: the outbox can publish a row twice (ADR-0034), and Kafka redelivers events after a consumer crashes before committing its offset. The version guard (ADR-0032) makes state events safe to reapply, but some events are facts or triggers with no version to compare: `VideoViewed` (processing it twice counts the view twice) and `TranscodingCompleted` sent to Notification (processing it twice sends two emails). We need to decide how consumers handle duplicates of these events.

## Decision Drivers

* Correct effects despite at-least-once delivery
* Keep Analytics' batched writes (ADR-0023) efficient
* Email cannot be part of a database transaction
* Learning value: understand when each idempotency technique fits
* Keep the number of patterns manageable

## Considered Options

* One generic inbox (processed-event table) for every consumer
* A strategy per type of effect
* Accept duplicates for non-state events

## Decision Outcome

Chosen option: "A strategy per type of effect". This was the recommended option, and it was accepted by the decision-maker.

**Every event carries a unique event ID** (a UUID). It is assigned when the outbox row is written, so a republished row keeps the same ID. It is used to detect duplicates, and for tracing and logging.

| Type of effect | Technique | Example |
|---|---|---|
| Applying entity state | Version guard (ADR-0032), so reapplying the same or older state is ignored | Engagement applying `VideoPublished` |
| Database side effect with no natural version | **Inbox**: record the event ID in a `processed_events` table in the same transaction as the effect, and skip IDs already seen; or a natural unique constraint where one exists | Media Processing job creation (unique constraint, ADR-0024) |
| Aggregated counts | **Offsets stored in Postgres**: write the batch's count increments and the consumed offsets for each partition in one transaction. On partition assignment, the consumer seeks to the stored offsets instead of using Kafka's committed offsets | Analytics view counts |
| External side effect | **Record after the effect**: send first, then record the event ID as handled. A crash between the two causes a rare duplicate, never a lost send | Notification emails |

### Justification

* **No one technique fits every effect.** A generic inbox (option A) would add a write per view event, undoing Analytics' batching, and it still cannot make email atomic. Accepting duplicates (option C) means counts are never exact and the system teaches nothing about idempotency.
* **Version guard for state.** It is already decided and already sufficient, so adding an inbox on top would be redundant.
* **Inbox or unique constraint for database side effects.** The dedupe record commits with the effect in one transaction, so the effect happens exactly once even if the event is redelivered. Where the domain already has a natural key, the constraint is simpler than a separate table.
* **Offsets in Postgres for Analytics.** The counts and the record of what has been counted commit together, so they cannot drift apart, and each view is counted exactly once without a per-event write. Batching (ADR-0023) and per-partition ownership (ADR-0033) are kept.
* **Record after sending for email.** Email cannot join a database transaction, so one failure must be accepted. A duplicate "your video is ready" email is a minor annoyance, while a lost one is a silent failure the user never learns about. At-least-once delivery is the safer choice for notifications.

The following are separate decisions: the retention and cleanup of inbox rows (they must be kept longer than any realistic redelivery window), the inbox schema, and how Analytics initialises stored offsets for a new partition.

### Consequences

* Good, because every effect is either exactly once (database effects, counts) or deliberately at least once (email)
* Good, because Analytics keeps its batched writes and gets exact counts
* Good, because it teaches four idempotency techniques and when each one applies
* Bad, because there are several patterns to design, document and test, and each consumer must pick the right one
* Bad, because Analytics manages its own offsets, so the Go Kafka client must support seeking to stored offsets on partition assignment (a requirement for choosing the Go client)
* Bad, because inbox tables grow and need cleanup
* Neutral, because users may occasionally receive a duplicate email

## Pros and Cons of the Options

### One generic inbox everywhere

* Good, because it is one uniform pattern
* Bad, because it adds a write per event (hurting Analytics' batching), it is redundant with the version guard, and it doesn't solve email

### Accept duplicates for non-state events

* Good, because it is the simplest option
* Bad, because counts are never exact, duplicate emails are tolerated, and there is little to learn
