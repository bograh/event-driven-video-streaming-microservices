---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Media Processing is one Go module with two entrypoints (transcoder and thumbnailer), deployed as separate containers

## Context and Problem Statement

ADR-0013 assigns transcoding and thumbnail generation to Media Processing. ADR-0050 makes thumbnails a separate, parallel consumer group on `VideoUploaded`. Transcodes are slow and memory-hungry and pause their partition while running (ADR-0043); thumbnail jobs are quick. How is the thumbnail consumer deployed relative to the transcoder?

## Decision Drivers

* Keep the service boundary from ADR-0013
* Isolate failures and resource usage between slow transcodes and quick thumbnails
* Scale each workload independently
* Share FFmpeg, storage and Kafka code without duplication

## Considered Options

* Same process: a second consumer group inside one Media Processing binary
* Same Go module, two entrypoints (`cmd/transcoder`, `cmd/thumbnailer`), separate containers
* A new Thumbnail service

## Decision Outcome

Chosen option: "Same Go module, two entrypoints, separate containers".

* Media Processing remains one service and one Go module, with shared internal packages (FFmpeg invocation, storage client, Kafka consumer/producer setup, error classification).
* `cmd/transcoder` and `cmd/thumbnailer` build two binaries, deployed as two containers, each with its own consumer group on `VideoUploaded`.
* Each deployable owns its own output sub-prefix within the video's storage prefix, and consumes `VideoDeleted` with its own consumer group to delete what it wrote (ADR-0047). Each handles its own "job finished after deletion" race.
* A service is not the same as a deployable: both containers belong to Media Processing's boundary and share its contracts.

Open: the exact storage key layout, and whether the two binaries ship as one image with different commands or as two images (implementation detail).

### Consequences

* Good, because a transcode crash or out-of-memory error doesn't take thumbnails down, and vice versa.
* Good, because each workload can be scaled and given resources separately.
* Good, because code is shared within the service boundary.
* Bad, because there are two containers to run, configure and observe.
* Bad, because there are two `VideoDeleted` consumers within one service, each with its own deletion record.
* Neutral, because ADR-0013 is unchanged; this refines how Media Processing is deployed.

## Pros and Cons of the Options

### Same process, second consumer group

* Good, because there's one deployable with all code shared.
* Bad, because the workloads share CPU and memory, a crash takes both down, and they can't scale separately.

### Same module, two entrypoints, separate containers

* Good, because it isolates failures and resources, scales independently and shares code.
* Bad, because there are two containers to operate.

### New Thumbnail service

* Good, because the boundaries are clean.
* Bad, because it would supersede part of ADR-0013 and duplicate FFmpeg, storage and cleanup code, with no benefit over two entrypoints.
