---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Inbox keyed by consumer group and event ID, kept longer than DLT retention

## Context and Problem Statement

ADR-0035 deduplicates database side effects with an inbox (`processed_events`) written in the same transaction as the effect, and left its schema and retention open. DLT records are kept 30 days (ADR-0078) and can be replayed through redrive topics (ADR-0056). If an inbox entry is purged before a replay, the effect is applied again. What is the inbox schema and retention?

## Decision Drivers

* Safe for every replay the system allows
* Independent consumers in one service must not block each other
* Bounded table size

## Considered Options

* Key (consumer group, event ID); retention longer than DLT retention
* Key event ID only; ~7-day retention
* Keep forever

## Decision Outcome

Chosen option: "Key (consumer group, event ID); retention longer than DLT retention", the recommendation accepted by the decision-maker.

* Table `processed_events(consumer_group text, event_id uuid, processed_at timestamptz)`, primary key `(consumer_group, event_id)`.
* The consumer inserts the row in the same transaction as the effect (`INSERT … ON CONFLICT DO NOTHING`); if no row was inserted, the event was already processed and the effect is skipped.
* Retention: **35 days** (longer than the 30-day DLT retention), purged in small batches by a scheduled job.
* Rule: inbox retention must always exceed DLT retention; changing one requires checking the other.

### Consequences

* Good, because any replay within DLT retention is deduplicated.
* Good, because consumer groups in the same service are isolated.
* Bad, because the table holds 35 days of event IDs for inbox-using consumers.
* Neutral, because consumers using the version guard, natural unique constraints or stored offsets (ADR-0035) don't use the inbox.

## Pros and Cons of the Options

### (consumer group, event ID), 35 days

* Good, because it's replay-safe and isolates consumers.
* Bad, because the table is larger.

### Event ID only, 7 days

* Good, because it's smaller.
* Bad, because consumer groups collide and old replays are reapplied.

### Forever

* Good, because nothing is ever reprocessed.
* Bad, because the table grows without bound.
