---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Video deletes the raw upload by consuming its own VideoDeleted event

## Context and Problem Statement

ADR-0047 requires Video to delete the raw upload after committing a deletion, retrying until it succeeds. It left the mechanism open.

## Decision Drivers

* Retry until success, with visibility of stuck deletions
* Reuse existing machinery rather than build a second retry mechanism

## Considered Options

* Consume its own `VideoDeleted`
* A cleanup-task table with a sweeper

## Decision Outcome

Chosen option: "Consume its own `VideoDeleted`". Bernard accepted the recommendation.

* Video has a consumer group, `video-upload-cleanup`, on `video.video-deleted.v1`. It deletes `uploads/{videoId}/source` and aborts any open multipart upload.
* Deleting a missing object counts as success, so redelivery is harmless.
* Failures use the library's retries, DLT and redrive (ADR-0036, ADR-0055, ADR-0056).

### Consequences

* Good, because it reuses the consumer, DLT and redrive machinery and shows a service reacting to its own event
* Bad, because the delete waits for a Kafka round trip

## Other options

A cleanup table with a sweeper: no round trip, but a second retry mechanism.
