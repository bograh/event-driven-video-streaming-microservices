---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# SSE fan-out across Notification instances uses a Kafka broadcast topic

## Context and Problem Statement

Notification stores every in-app notification in an inbox and pushes it over SSE (ADR-0063). With several instances, the instance that handles an event and writes the inbox item may not be the one holding the recipient's SSE connection (ADR-0027). How do inbox items reach the right instance?

## Decision Drivers

* Every connected session receives its notifications, whichever instance it's on
* No new infrastructure if possible
* Missed pushes are acceptable because the inbox is the backstop (ADR-0063)
* Learning value: the broadcast consumption pattern

## Considered Options

* A Kafka broadcast topic
* Redis pub/sub
* A single Notification instance
* Postgres `LISTEN/NOTIFY`

## Decision Outcome

Chosen option: "A Kafka broadcast topic".

* After committing an inbox item, the writing instance publishes it to `notification.inbox-item-created.v1`, keyed by recipient user ID.
* **Every** Notification instance reads that topic and pushes each item to its local SSE connections for that recipient, if any.
* Broadcast reading uses **direct partition assignment without a consumer group**: each instance assigns itself all partitions, starts at the latest offset and commits nothing. This avoids a pile-up of per-instance consumer groups.
* The topic is an internal signal, not a business event: it is produced directly after the inbox commit, not through the outbox. A lost signal only delays the push; the client recovers the item from the inbox on reconnect (`Last-Event-ID`, ADR-0063). Retention is short (hours).

### Consequences

* Good, because SSE works with any number of instances and no new infrastructure.
* Good, because it teaches broadcast consumption (no group, start at latest) as the counterpart to work-sharing consumer groups.
* Good, because the inbox makes lost or late signals harmless.
* Bad, because every instance reads every item, even for users it isn't serving (fine at this scale).
* Bad, because a push can be missed if the signal is lost or arrives during an instance restart; the user sees it on the next reconnect or inbox fetch.
* Neutral, because this is a deliberate exception to the outbox rule for an internal, recoverable signal.

## Pros and Cons of the Options

### Kafka broadcast topic

* Good, because it needs no new infrastructure and teaches the broadcast pattern.
* Bad, because every instance reads everything, with slightly more latency.

### Redis pub/sub

* Good, because it's the textbook answer with very low latency.
* Bad, because it adds a Redis dependency to the Go Notification service.

### Single instance

* Good, because it's the simplest.
* Bad, because it gives up horizontal scaling.

### Postgres `LISTEN/NOTIFY`

* Good, because it uses the existing database.
* Bad, because payloads are small, it ties fan-out to the database, and it's uncommon in Kafka-centric systems.
