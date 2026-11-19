---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Analytics deletes a video's counts when the video is deleted, and keeps a tombstone for 35 days

## Context and Problem Statement

ADR-0066 left open what Analytics does when a video is deleted. A view already in flight can arrive afterwards and would recreate the row.

## Considered Options

* Delete the counts and keep a 35-day tombstone
* Keep the counts, marked deleted
* Do nothing

## Decision Outcome

Chosen option: "Delete the counts and keep a tombstone". Bernard accepted the recommendation.

* On `video-deleted`, Analytics deletes the video's total and daily rows and writes a tombstone. Views for a tombstoned video are dropped. Tombstones are purged after 35 days (ADR-0085).
* All counts are public (ADR-0075), so Analytics needs no copy of videos; `video-deleted` is the only video event it reads.

### Consequences

* Good, because nothing is kept for a video that no longer exists, and late views can't bring it back
* Bad, because a deleted video's history is lost
