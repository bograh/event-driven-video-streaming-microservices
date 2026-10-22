---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Sent outbox rows are kept for a retention period, then purged

## Context and Problem Statement

ADR-0034 left open how sent outbox rows are cleaned up. Rows are marked sent after Kafka acknowledges them (ADR-0081, ADR-0082). What happens to them afterwards?

## Decision Drivers

* Local history of what a service published, for debugging
* A small, fast outbox table
* Minimal operational machinery

## Considered Options

* Mark sent; purge sent rows older than a retention period
* Delete each row on acknowledgement
* Partition the table by day and drop old partitions

## Decision Outcome

Chosen option: "Mark sent; purge sent rows older than a retention period".

* Rows record `sent_at` when acknowledged.
* A scheduled cleanup in each service deletes sent rows whose `sent_at` is older than the retention period, in small batches. Default retention: **3 days**, configurable per service.
* Unsent rows are never purged.
* Indexes support both the sweeper (unsent rows by `created_at`) and the purge (sent rows by `sent_at`), e.g. partial indexes.

### Consequences

* Good, because recent publishing history is queryable in each service's database.
* Good, because the table stays bounded.
* Bad, because there's one more scheduled job per service.
* Neutral, because with several instances the purge may run concurrently; deletes are idempotent.

## Pros and Cons of the Options

### Retention then purge

* Good, because it keeps debugging history with a bounded table.
* Bad, because it needs a periodic job.

### Delete on acknowledgement

* Good, because the table only holds unsent rows and no job is needed.
* Bad, because there's no local history.

### Daily partitions

* Good, because cleanup is free at high volume.
* Bad, because partition management is overkill at this scale.
