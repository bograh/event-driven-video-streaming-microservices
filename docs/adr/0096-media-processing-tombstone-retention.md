---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Media Processing keeps deletion tombstones for 35 days

## Context and Problem Statement

ADR-0047 has Media Processing record a tombstone when a video is deleted, so a job finishing later deletes its output and publishes nothing. How long tombstones are kept was left open.

## Decision Drivers

* A replayed or redelivered `VideoUploaded` for a deleted video must still be recognised
* Bounded storage
* The same rule as similar data elsewhere

## Considered Options

* 35 days, then purged
* Kept forever
* Deleted once the outputs are gone

## Decision Outcome

Chosen option: "35 days, then purged". Bernard accepted the recommendation.

* This is the inbox rule (ADR-0085): retention is longer than DLT retention (30 days, ADR-0078), so any record that can still be replayed meets its tombstone.
* A daily purge, with a 1-minute initial delay (ADR-0088), deletes tombstones older than 35 days, in batches.
* The transcoder and the thumbnailer each keep their own tombstones in the `media` database (ADR-0051).

### Consequences

* Good, because replays within DLT retention are handled and storage is bounded
* Bad, because a `VideoUploaded` replayed more than 35 days after deletion would be processed again. Video still rejects its results (ADR-0042), but storage would hold orphaned outputs until cleaned manually

## Other options

Kept forever: always correct and tiny at this scale, but unbounded. Deleted with the outputs: smallest, but a late redelivery could recreate outputs.
