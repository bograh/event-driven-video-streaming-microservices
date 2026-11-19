---
status: accepted (CLI path refined by ADR-0162)
date: 2026-10-22
decision-makers: Bernard Ograh
---

# DLT replay copies records to a per-group redrive topic, driven by a generic CLI and an admin API endpoint

## Context and Problem Statement

Failed records land in `<topic>.<consumer-group>.dlt` (ADR-0055). After a bug fix or an outage, they need reprocessing by the failing group only. Replayed records are older than records processed since; the version guard and precondition checks (ADR-0032) and the idempotency techniques (ADR-0035) make that safe. How are DLT records replayed?

## Decision Drivers

* Replay reaches only the failing consumer group
* Minimal changes to consumer code, the same approach in Java and Go
* Nothing loops without someone deciding to replay it
* The DLT keeps its history
* Replay can be triggered from an admin dashboard as well as the command line

## Considered Options

* Per-group redrive topic with a generic replay CLI
* The service replays its own DLT on demand
* Republish to the original topic
* Manual replay with Kafka UI or kcat

## Decision Outcome

Chosen option: "Per-group redrive topic with a generic replay CLI", extended by the decision-maker with an API endpoint that an admin dashboard can call.

* Each consumer group also consumes `<topic>.<consumer-group>.redrive`, using the same handler as the main topic.
* Replay **copies** selected records from `<topic>.<consumer-group>.dlt` to the matching `.redrive` topic. Selection is by offset range, key or time window, with a dry-run mode that lists what would be copied. Records are copied, not moved, so the DLT keeps its history.
* Copied records keep their original key (so partitioning matches, ADR-0033), value and event ID, and gain headers recording the replay (source DLT offset, time, who triggered it).
* A record that fails again during redrive goes back to the DLT through the normal classification (ADR-0036), so nothing loops automatically.
* The replay logic is one shared Go component, exposed two ways:
  * a **CLI** for local and operational use;
  * an **API endpoint** that the **admin dashboard** calls to list DLT records and trigger a replay.

Open (separate decisions): which deployable hosts the replay API; how admin access is authorised (e.g. an admin role issued by Identity); what the admin dashboard is and where it lives; whether replays are audited beyond the record headers; DLT and redrive retention.

### Consequences

* Good, because replay is scoped to one group and consumer code barely changes.
* Good, because one tool serves every service, in both languages.
* Good, because operators can replay from a dashboard without shell access to the cluster.
* Bad, because there is one more topic per consumer group (`.redrive`).
* Bad, because an admin API that can reprocess records is a privileged surface that needs authorisation and auditing.
* Neutral, because the CLI and the API share one implementation, so their behaviour can't drift.

## Pros and Cons of the Options

### Per-group redrive topic with a generic replay CLI

* Good, because replay is scoped, generic and keeps the DLT history.
* Bad, because it adds a topic per group.

### The service replays its own DLT

* Good, because there are no extra topics.
* Bad, because each service implements replay itself, with bookkeeping for records that fail during replay.

### Republish to the original topic

* Good, because it's the simplest tool.
* Bad, because every consumer group reprocesses the record, which is noisy and risky (e.g. a duplicate email after a crash).

### Manual replay with Kafka UI or kcat

* Good, because there's nothing to build.
* Bad, because it's error-prone and teaches little.
