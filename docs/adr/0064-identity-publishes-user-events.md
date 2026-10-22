---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Identity publishes user lifecycle events with full user state

## Context and Problem Statement

Notification needs recipients' email addresses (ADR-0063), and Engagement will likely need display names for comments. Services are async-only by default (ADR-0026), so they can't call Identity at request time. How does user data reach other services?

## Decision Drivers

* Consistent with the patterns already decided: outbox (ADR-0034), full state and version guard (ADR-0026, ADR-0032), entity-ID keys (ADR-0033)
* Consumers keep working when Identity is down
* User deletion must propagate so others can clean up
* Personal data shouldn't spread to services that don't own it more than necessary

## Considered Options

* Identity publishes user lifecycle events with full user state
* Same, but trimmed events with email in a separate contact event
* Owner's email included in Video's events
* Notification calls Identity synchronously (an exception to ADR-0026)

## Decision Outcome

Chosen option: "Identity publishes user lifecycle events with full user state".

* Identity publishes through the outbox:
  * `identity.user-registered.v1`
  * `identity.user-details-changed.v1` (email, display name or roles changed)
  * `identity.user-deleted.v1` (tombstone)
* Each event carries the full user state (user ID, email, display name, roles) and the user's version, keyed by user ID.
* Consumers that need user data (Notification, Engagement) keep their own copies, applied through the version guard. On `user-deleted`, each consumer cleans up its own data about that user.

Open (separate decisions): how a new consumer obtains users that already exist (compacted topic, retention or backfill); what each consumer does on user deletion (e.g. Engagement's comments, Video's videos owned by the user); whether the email-verification state is part of the user state.

### Consequences

* Good, because consumers have the user data they need without calling Identity.
* Good, because the same patterns apply to a second entity, and user deletion propagates as an event.
* Bad, because every consumer receives the email address and roles, including services that don't use them (accepted for this project).
* Bad, because a changed email reaches Notification only after the event is consumed, so an email could go to the old address briefly.
* Neutral, because roles in the event are informational; authorisation still uses token or session claims (ADR-0058).

## Pros and Cons of the Options

### Full-state user events

* Good, because it's consistent with the existing patterns and propagates deletion.
* Bad, because personal data reaches every consumer.

### Trimmed events with a separate contact event

* Good, because the email reaches only Notification, a real privacy pattern.
* Bad, because there are more event types and it bends ADR-0026's full-state rule.

### Owner's email in Video's events

* Good, because Notification needs no user copy.
* Bad, because Video would hold emails it doesn't own, and engagement notifications still need them.

### Synchronous call to Identity

* Good, because data is always fresh and nothing is copied.
* Bad, because it breaks the async default, needs a circuit breaker, and Identity outages stop notifications.
