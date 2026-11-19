---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Analytics keeps a total and daily view counts per video, bucketed by the view's own time

## Context and Problem Statement

Which counts does Analytics keep? (Deferred to phase 4 by spec §13.2.)

## Considered Options

* A total plus daily buckets
* A total only
* A total, daily buckets and unique viewers

## Decision Outcome

Chosen option: "A total plus daily buckets". Bernard accepted the recommendation.

* Each video has a running total, and a count per UTC day.
* The day is taken from the view's own time (event time, the `occurred-at` header, ADR-0076), not the time it is processed, so late views land on the right day.
* Both are updated in the same batched transaction as the stored offsets (ADR-0035).

### Consequences

* Good, because it teaches event-time bucketing for one extra table
* Bad, because a video watched for years has one row per active day
