---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Engagement owns like and comment counts and publishes like and comment events

## Context and Problem Statement

Engagement owns views, likes and comments (ADR-0013, ADR-0052). Views flow to Analytics (ADR-0052, ADR-0053). Where are like and comment counts kept, and which engagement events are published?

## Decision Drivers

* Counts the user just changed should be exact and immediately visible
* Owners should be able to hear about engagement on their videos (Notification)
* Idempotency via natural keys where possible (ADR-0035)
* Learning value: a second, non-video event source

## Considered Options

* Engagement owns its counts and publishes facts for notifications
* Engagement publishes events and Analytics computes all counters
* Engagement publishes nothing for likes and comments
* Engagement owns its counts and publishes comment events only

## Decision Outcome

Chosen option: "Engagement owns its counts and publishes facts for notifications".

* Engagement keeps like and comment counts per video in its own database, updated in the same transaction as the like or comment.
* A like has a unique constraint on (user, video), so a repeated like is a no-op and emits nothing.
* Engagement publishes, through the outbox (ADR-0034):
  * `engagement.comment-added.v1`
  * `engagement.comment-deleted.v1`
  * `engagement.video-liked.v1`
  * `engagement.video-unliked.v1`
* Notification consumes them to tell video owners about engagement on their videos. Analytics remains focused on views.
* Engagement only accepts likes and comments on videos that are READY and not deleted, using its copy of the video from Video's events (ADR-0032 precondition checks, ADR-0060).

Open (separate decisions): event fields; partition keys for these events (ADR-0033 defaults to the entity ID; likes and comments may be better keyed by video ID); which of these events Notification actually turns into notifications (e.g. batching likes); comment editing and threading.

### Consequences

* Good, because counts are exact and immediately consistent for the user.
* Good, because Notification gets a second, non-video event source.
* Good, because likes are idempotent through a natural unique constraint.
* Bad, because there are four more topics, all through the outbox.
* Neutral, because Analytics doesn't see likes or comments; it could subscribe later without changes to Engagement.

## Pros and Cons of the Options

### Engagement owns counts and publishes facts

* Good, because counts are exact and the events enable notifications.
* Bad, because it adds four topics.

### Analytics computes all counters

* Good, because aggregation is in one place, and it teaches decrements in stream aggregation.
* Bad, because a user's own like doesn't appear in the count straight away, and it duplicates data Engagement already has exactly.

### Publish nothing

* Good, because it's the simplest.
* Bad, because there are no engagement notifications, and Engagement becomes an isolated CRUD service.

### Comment events only

* Good, because there are fewer topics.
* Bad, because there are no like notifications, and future consumers of likes need a new event.
