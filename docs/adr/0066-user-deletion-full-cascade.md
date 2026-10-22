---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# User deletion cascades fully through events

## Context and Problem Statement

Identity publishes `identity.user-deleted.v1` (ADR-0064). A user owns videos (Video), likes and comments (Engagement), and an inbox plus a copy of their details (Notification). What does each service do when a user is deleted?

## Decision Drivers

* Deleting a user actually erases their data (a right-to-erasure style flow)
* Reuse existing flows (video deletion, storage cleanup) rather than inventing new ones
* Each service deletes only its own data (ownership, as in ADR-0047)
* Every step is idempotent and safe to redeliver (ADR-0035)

## Considered Options

* Full cascade through events
* Delete videos, anonymise engagement
* Deactivate the user only

## Decision Outcome

Chosen option: "Full cascade through events", the recommendation accepted by the decision-maker.

* **Identity** deletes the user and publishes `identity.user-deleted.v1` and a tombstone on `identity.user-state.v1` (ADR-0065). The user can no longer log in.
* **Video** reacts to `user-deleted` (event topic) by deleting each of the user's videos through the normal deletion path. Each deletion emits `video.video-deleted.v1` and a state tombstone, so Media Processing's storage cleanup (ADR-0047) and every other consumer react exactly as for a manual delete. Videos already deleted are skipped, so redelivery is safe. Uploads in progress for the user are abandoned and left to the orphan sweeper (ADR-0007).
* **Engagement** reacts by deleting the user's likes and comments on any video, adjusting the counts, and emitting `engagement.video-unliked.v1` and `engagement.comment-deleted.v1` for them. It also drops its copy of the user.
* **Notification** reacts by deleting the user's inbox and its copy of the user. Notification ignores the resulting unlike and comment-deleted events, as ADR-0063 already routes them to nobody.
* Engagement removing likes and comments **because a video was deleted** (not because a user was) is a video-deletion behaviour and doesn't emit per-item events; consumers holding copies already react to `video-deleted`.

Open: what Analytics keeps for deleted videos (aggregate counts aren't personal data); a grace period or "undo" before deletion; how long the deleted user's events remain in event topics (retention).

### Justification

It's a real erasure flow built entirely from flows that already exist, and it shows one event fanning out into a multi-level cascade across services.

### Consequences

* Good, because user data is erased everywhere it was copied.
* Good, because video deletion and storage cleanup are reused unchanged.
* Good, because each service handles only its own data.
* Bad, because deleting a prolific user produces a burst of events (one `video-deleted` per video, one per like and comment), which consumers must absorb.
* Bad, because comments disappear from conversations on other users' videos.
* Neutral, because the deleted user's data remains in event topics until retention expires; state topics drop it after compaction.

## Pros and Cons of the Options

### Full cascade through events

* Good, because it erases data and reuses existing flows.
* Bad, because it causes event bursts and removes comments from others' videos.

### Delete videos, anonymise engagement

* Good, because conversations on others' videos remain readable.
* Bad, because it's a second deletion policy, and personal data can remain in comment text.

### Deactivate only

* Good, because it's the simplest.
* Bad, because nothing is erased and no cascade is learned.
