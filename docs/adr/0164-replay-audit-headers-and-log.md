---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Replays are audited by record headers and one structured log line

## Context and Problem Statement

Replayed records carry headers naming the admin and the source (ADR-0056). Is more audit needed? (Deferred to phase 5 by spec §13.2.)

## Considered Options

* Headers plus a structured log line
* An audit topic
* A Postgres table

## Decision Outcome

Chosen option: "Headers plus a structured log line". Bernard accepted the recommendation.

Each replay call writes one structured log line: the admin, the DLT topic, the selection, dry run or not, and how many records were copied. All replays go through Operations (ADR-0162), so this is the only place that logs them.

### Consequences

* Good, because there's nothing new to build or store
* Bad, because the history lasts only as long as the logs are kept
