---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Thumbnails are produced by a separate, parallel step that Video fans in

## Context and Problem Statement

Thumbnail generation is in scope (ADR-0002). Transcoding is triggered by `VideoUploaded` and reports back to Video, which owns the video lifecycle (ADR-0042). A thumbnail could be produced inside the transcode job or as an independent step. How are thumbnails produced, and how does Video combine the results?

## Decision Drivers

* A thumbnail failure must not block or fail playback
* A quick thumbnail shouldn't wait behind a long transcode on a paused partition (ADR-0043)
* Learning value: fan-out to several consumer groups, and fan-in of results arriving in any order at the owner
* Keep Video the sole owner of lifecycle state (ADR-0042)

## Considered Options

* Inside the transcode job
* A separate, parallel step
* Parallel step plus a scrubbing preview track (sprite sheets + WebVTT)
* Parallel step plus owner-uploaded custom thumbnails

## Decision Outcome

Chosen option: "A separate, parallel step", the recommendation accepted by the decision-maker.

* **Fan-out:** a thumbnail consumer with its own consumer group consumes `VideoUploaded`, independently of the transcoding consumer group. It extracts a frame, writes the image to storage under deterministic keys for the video, and publishes `ThumbnailGenerated` (with the image key) or `ThumbnailFailed` (with a reason).
* **Fan-in at Video:** Video is the only consumer of the thumbnail result events, as with transcoding results (ADR-0042). It records the thumbnail whenever it arrives, in any order relative to the transcoding result:
  * READY depends only on transcoding. A video can be READY with no thumbnail yet; clients show a placeholder.
  * A thumbnail arriving while the video is still PROCESSING, READY or FAILED is recorded.
  * A thumbnail result for a deleted video is ignored (ADR-0032 precondition checks).
  * `ThumbnailFailed` leaves the video without a thumbnail (placeholder); it never changes the video's lifecycle state.
* Whatever produces thumbnails also deletes them when the video is deleted (ADR-0047), including handling a thumbnail job that finishes after deletion.
* Errors follow the classification from ADR-0036: bad input publishes `ThumbnailFailed`, not a DLT entry.

Open (separate decisions): whether the thumbnail consumer lives in Media Processing or a new service; how thumbnails are served (e.g. under the `/media` route from ADR-0049); which frame is chosen and the image size/format; whether Video exposes the thumbnail in its own events (e.g. for Notification).

### Justification

The separate step shows fan-out and fan-in, which are core event-driven patterns this project exists to learn. It also isolates thumbnail failures from playback, and quick thumbnail jobs don't queue behind slow transcodes.

### Consequences

* Good, because thumbnail and transcoding progress and fail independently.
* Good, because Video's version and precondition checks (ADR-0032) are exercised on results arriving in any order.
* Good, because a thumbnail failure never blocks playback.
* Bad, because there are more events (`ThumbnailGenerated`, `ThumbnailFailed`), more consumer code and more state in Video.
* Bad, because the source upload is read twice (once per step).
* Neutral, because clients must handle a READY video with no thumbnail.

## Pros and Cons of the Options

### Inside the transcode job

* Good, because it's the simplest: one job, one result and one event.
* Bad, because a thumbnail failure fails the whole job, and the thumbnail waits for the transcode.
* Bad, because it teaches nothing new about event flow.

### A separate, parallel step

* Good, because it teaches fan-out and fan-in, and failures are isolated.
* Bad, because it adds events, states and edge cases (a thumbnail for a processing or deleted video).

### Parallel step plus a scrubbing preview track

* Good, because hover previews on the seek bar are a nice feature.
* Bad, because it adds nothing to the event flow beyond the parallel step.

### Parallel step plus owner-uploaded custom thumbnails

* Good, because it's realistic.
* Bad, because it adds an upload flow and an override rule to the thumbnail state.
