---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Video lifecycle states: AWAITING_UPLOAD, PROCESSING, READY, FAILED, EXPIRED, DELETED

## Context and Problem Statement

The spec's lifecycle (§6.3) left the exact state names to phase 1.

## Decision Drivers

* Names describe what Video actually knows
* Deleted videos remain as tombstones so late results can be rejected (ADR-0032, ADR-0042)

## Considered Options

* Keep the six spec names
* Rename AWAITING_UPLOAD to UPLOADING
* Drop EXPIRED and hard-delete orphans

## Decision Outcome

Chosen option: "Keep the six spec names". Bernard accepted the recommendation.

* `AWAITING_UPLOAD` → `PROCESSING` (complete-upload) → `READY` or `FAILED`. A late success takes `FAILED` → `READY` (ADR-0044).
* `EXPIRED`: the orphan sweeper found no completed upload in time (ADR-0007, ADR-0101).
* `DELETED`: a soft-delete tombstone row. Every state except `DELETED` can move to `DELETED`. `EXPIRED` and `DELETED` are terminal.
* The Protobuf enum is `VideoStatus`, with `VIDEO_STATUS_UNSPECIFIED` first.

### Consequences

* Good, because the names match the ADRs and keep history
* Bad, because tombstone rows stay in the `video` table (a cleanup policy can come later)

## Other options

UPLOADING: shorter, but implies Video sees bytes flowing. Dropping EXPIRED: fewer states, but history is lost.
