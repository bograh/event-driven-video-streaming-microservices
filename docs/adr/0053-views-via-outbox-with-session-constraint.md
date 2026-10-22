---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# `VideoViewed` is published through the outbox, with a unique playback-session constraint in Engagement

## Context and Problem Statement

Views are reported by the player to Engagement, with a client-generated playback-session ID as the idempotency key (ADR-0052). Analytics stores consumed offsets with its counts (ADR-0035), which prevents a *redelivered Kafka record* from being counted twice. It does not prevent *two distinct records with the same event ID* from being counted twice. Those can come from:

* client retries of the same view report, if nothing deduplicates them before publishing;
* the outbox (ADR-0034): the relay publishes a row, crashes before marking it sent, and the sweeper publishes it again.

How is `VideoViewed` published, and where are duplicates stopped?

## Decision Drivers

* Client retries must not double-count
* Reliable publishing, consistent with the outbox pattern (ADR-0034)
* Keep Analytics' batched counting (ADR-0023, ADR-0035)
* Be explicit about any remaining duplicate window

## Considered Options

* Outbox plus a unique playback-session constraint in Engagement
* The same, plus deduplication by event ID in Analytics
* Direct produce with no outbox and no database write
* Direct produce, accepting approximate counts

## Decision Outcome

Chosen option: "Outbox plus a unique playback-session constraint in Engagement", the recommendation accepted by the decision-maker.

* For each view report, Engagement inserts a `views` row with a unique constraint on `playback_session_id` and the `VideoViewed` outbox row in one transaction.
* A retried report hits the constraint. Engagement returns success without writing a new outbox row, so no second event is emitted.
* Publishing then follows ADR-0034 (publish right after commit, sweeper as backstop).
* **Known, accepted gap:** if the relay publishes a row and crashes before marking it sent, the sweeper republishes it with the same event ID, and Analytics counts that view twice. This is rare and is accepted. It is a documented limitation of ADR-0035's Analytics strategy, which is otherwise unchanged.

Open: retention of `views` rows (they must be kept at least as long as a client could retry), and whether Engagement uses the rows for anything else.

### Justification

The unique constraint deduplicates client retries exactly with a natural key, and the outbox keeps publishing reliable. One database write per view is acceptable at this scale. Closing the remaining outbox window would need a per-event write in Analytics, which ADR-0035 rejected because it undoes batching. A rare double count is an acceptable price.

### Consequences

* Good, because client retries never double-count.
* Good, because a view is never lost once Engagement has accepted it.
* Good, because Analytics' batching is preserved.
* Bad, because there is a database write per view in Engagement, plus outbox traffic.
* Bad, because counts are exact except in the rare outbox republish case.
* Neutral, because the gap is documented here rather than by editing ADR-0035.

## Pros and Cons of the Options

### Outbox plus unique playback-session constraint

* Good, because client retries are deduplicated exactly and publishing is reliable.
* Bad, because the rare outbox republish can still double-count.

### Plus deduplication by event ID in Analytics

* Good, because counts are exact end to end.
* Bad, because it adds a write per view event in Analytics, undoing batching (rejected in ADR-0035).

### Direct produce, no outbox

* Good, because it's the fastest and is the realistic choice for high-volume telemetry.
* Bad, because client retries double-count unless the event ID is derived from the session ID and someone deduplicates on it.

### Direct produce, approximate counts

* Good, because it's the simplest.
* Bad, because counts are never exact, which weakens the idempotency lesson.
