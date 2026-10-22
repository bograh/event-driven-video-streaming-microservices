---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# On video deletion, each service deletes the storage objects it wrote

## Context and Problem Statement

A deleted video leaves objects in S3/SeaweedFS:

* the raw upload, written through a pre-signed URL issued by Video (storage per ADR-0008);
* the HLS output (master and rendition playlists, init and media segments) written by Media Processing under deterministic per-video keys (ADR-0043, ADR-0045).

A transcode may still be running when the video is deleted. Under ADR-0044, Video ignores late results for deleted videos, but Media Processing would already have written the files. Who deletes these objects, and how is the in-flight job race handled?

## Decision Drivers

* Ownership: whoever writes data owns its lifecycle; no service should depend on another service's storage layout
* Fits choreography with Video owning the video lifecycle (ADR-0042): other services react to Video's events
* Deletion must be safe to redeliver (ADR-0035)
* No orphaned output from jobs that finish after deletion
* The user's delete request shouldn't depend on storage availability

## Considered Options

* Each service deletes what it wrote, triggered by `VideoDeleted`
* Video deletes everything in a background job after commit
* Delete synchronously in the HTTP delete request
* No explicit deletion; lifecycle rules or an orphan sweeper

## Decision Outcome

Chosen option: "Each service deletes what it wrote".

* **Video** deletes the raw upload after committing the deletion. The trigger and retry mechanism are left to implementation (e.g. consuming its own `VideoDeleted` event, or an outbox-driven task). It must retry until the delete succeeds.
* **Media Processing** consumes `VideoDeleted` and deletes every object under that video's output prefix. Deleting by prefix is idempotent, so redelivery is harmless.
* **The in-flight race:** Media Processing records that the video was deleted, in its own deletion record (a tombstone). Before publishing a result, a job checks for that record. If it's there, the job deletes its own output and publishes nothing. If `VideoDeleted` arrives while a job is running for the same video, the job is cancelled, in the same way as on partition revocation (ADR-0043). Both events are keyed by video ID (ADR-0033), so they land on the same partition in order. A job that is still running is on a paused partition, though, so the deletion is only seen after the job finishes. The check before publishing handles that.
* Storage deletion failures are classified and retried like any other side effect (ADR-0036).

Open (separate decisions): how long tombstones are kept and how they're cleaned up, and whether to add a periodic sweeper for deleted-video objects as a backstop (ADR-0007's sweeper covers only uploads that never completed).

### Consequences

* Good, because each service only knows its own storage keys.
* Good, because cleanup is event-driven and idempotent.
* Good, because the delete request returns without touching storage.
* Good, because the race between deletion and a running transcode is handled explicitly.
* Bad, because Media Processing gains a new consumer (`VideoDeleted`) and a deletion record it must store and eventually clean up.
* Bad, because objects linger briefly after deletion until the consumers catch up. Video must stop serving playback for a deleted video immediately and not rely on the objects being gone.
* Neutral, because if `VideoDeleted` is dead-lettered, the output stays until the event is replayed (or a future sweeper finds it).

## Pros and Cons of the Options

### Each service deletes what it wrote

* Good, because it follows data ownership and the choreography in ADR-0042.
* Good, because prefix deletion is idempotent.
* Bad, because it adds a consumer, a tombstone and a race to handle.

### Video deletes everything in a background job

* Good, because there's one owner and no new consumer.
* Bad, because Video becomes coupled to Media Processing's storage layout.
* Bad, because a job that writes output after Video's cleanup still leaves orphans.

### Synchronous deletion in the HTTP request

* Good, because it's the simplest option.
* Bad, because the user's request depends on storage availability.
* Bad, because it has the same race and coupling as the background-job option.

### Lifecycle rules or an orphan sweeper only

* Good, because it's robust as a backstop.
* Bad, because deletion is slow and indirect.
* Bad, because SeaweedFS's support for S3 lifecycle rules is limited.
