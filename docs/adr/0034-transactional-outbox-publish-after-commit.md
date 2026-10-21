---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Transactional outbox: publish right after commit, with a sweeper as backstop

## Context and Problem Statement

Each producing service must save a change in its own PostgreSQL database (ADR-0022) and publish the matching event to Kafka (ADR-0005). These are two systems with no shared transaction. A crash between the two steps either loses the event (state saved, event never published) or publishes an event for a change that was never saved. Consumers' read models (ADR-0026) and the version guard (ADR-0032) depend on events reliably reaching Kafka.

## Decision Drivers

* No lost events, and no events for changes that were never saved
* Low publish latency
* No new infrastructure
* Learn the pattern by building it, in both Java and Go
* Minimal database load when idle

## Considered Options

* Transactional outbox with an in-app relay
  * triggered by fixed-interval polling
  * triggered by Postgres LISTEN/NOTIFY, plus a slow fallback check
  * publish right after commit, with the outbox as a backstop
  * adaptive polling
* Transactional outbox with change data capture (Debezium on Kafka Connect)
* Publish after commit, best effort (no outbox)
* Listen to yourself (publish first, consume own event to update the database)

## Decision Outcome

Chosen option: "Transactional outbox with an in-app relay, publishing right after commit, with the outbox as a backstop".

1. **Same transaction.** The service writes the state change and an outbox row (the serialized event, its topic, its key, and a created timestamp) in one database transaction. Either both are saved or neither is.
2. **Immediate publish.** After the transaction commits, the service publishes the event to Kafka. When Kafka acknowledges it, the service marks the outbox row as sent.
3. **Backstop sweeper.** A background sweeper in the same service periodically finds rows that are still unsent and older than a grace period, publishes them, and marks them sent. This covers crashes between commit and publish, Kafka outages, and failed acknowledgements.

Delivery is at least once: an event can be published twice (e.g. a crash after Kafka acknowledged the event but before the row was marked sent, or both the immediate publish and the sweeper sending a row). Many threads and instances publish at the same time, so per-entity order in Kafka is not strictly guaranteed. Consumers stay correct through the version guard (ADR-0032), which ignores stale and duplicate state.

The following are separate decisions: the sweeper interval and grace period, how the sweeper avoids double-publishing across instances (e.g. `FOR UPDATE SKIP LOCKED` or an advisory lock), whether the HTTP response waits for the Kafka acknowledgement, producer settings (acks, idempotence, retries), and how sent rows are cleaned up.

### Consequences

* Good, because no event is lost: every committed change has an outbox row that will eventually be published
* Good, because no event is published for a change that was rolled back
* Good, because publish latency is low in the normal case, with no polling or listener connection
* Good, because the sweeper is cheap: it only finds work after failures
* Good, because there is no new infrastructure, and the pattern is built by hand in both languages
* Bad, because per-entity order in Kafka is not guaranteed, so the version guard fires more often than with a single ordered relay
* Bad, because duplicates are expected, so consumers must tolerate them (handled for state events by the version guard; other events need an idempotency decision)
* Bad, because every service needs an outbox table, a sweeper, and cleanup of sent rows
* Neutral, because if the immediate publish fails, the event is delayed until the next sweep

## Pros and Cons of the Options

### In-app relay with fixed-interval polling

* Good, because it is simple and keeps per-entity order with a single relay
* Bad, because latency depends on the interval, and it loads the database even when idle

### In-app relay with LISTEN/NOTIFY

* Good, because delivery is near-instant with little load
* Bad, because notifications are not durable, so it still needs a fallback check, plus a held listener connection

### Adaptive polling

* Good, because it is simple and durable
* Bad, because it is still polling: latency when idle depends on the backoff ceiling

### Change data capture with Debezium

* Good, because latency is low and order comes from the write-ahead log
* Bad, because it needs Kafka Connect, Debezium, and logical replication slots, and a stuck slot can fill the disk

### Publish after commit, best effort

* Good, because it is the simplest option
* Bad, because events are lost on a crash, leaving read models wrong forever with nothing to detect it

### Listen to yourself

* Good, because Kafka is the single source of truth, with no outbox table
* Bad, because the service can't read its own writes straight away, and validation before publishing is harder
