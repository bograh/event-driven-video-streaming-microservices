---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Video event catalogue: lifecycle transition events plus one `video-details-changed` event

## Context and Problem Statement

Video owns the video lifecycle (ADR-0042). Events carry the entity's full state and version (ADR-0026, ADR-0032), one topic per event type (ADR-0031), named `<owning-service>.<event>.v<major>` (ADR-0054). The lifecycle transitions are clear, but some changes aren't transitions: a thumbnail arriving after READY (ADR-0050), or the owner editing the title or description. Video's version goes up either way, and if nothing is published, consumers' copies go stale. Which events make up the video catalogue, and how are attribute changes published?

## Decision Drivers

* Consumers' copies of a video stay current
* Keep per-event-type topics (ADR-0031) so consumers like Notification react to specific facts
* The version guard (ADR-0032) makes applying events in any order safe
* Don't multiply topics as fields are added

## Considered Options

* Transition events plus one `video-details-changed` event
* Transition events plus one event per attribute
* Transition events only; attribute changes not published
* A single `video-changed` state stream replacing the transition events

## Decision Outcome

Chosen option: "Transition events plus one `video-details-changed` event", the recommendation accepted by the decision-maker.

| Topic | Producer | Expected consumers | When |
|---|---|---|---|
| `video.video-uploaded.v1` | Video | transcoder, thumbnailer | Complete-upload succeeds (state → PROCESSING) |
| `media-processing.transcoding-completed.v1` | Media Processing | Video only | Transcode succeeded |
| `media-processing.transcoding-failed.v1` | Media Processing | Video only | Transcode failed (reason code) |
| `media-processing.thumbnail-generated.v1` | Media Processing | Video only | Thumbnail produced |
| `media-processing.thumbnail-failed.v1` | Media Processing | Video only | Thumbnail failed (reason code) |
| `video.video-ready.v1` | Video | Engagement, Notification, Analytics | PROCESSING → READY (includes the playback path) |
| `video.video-processing-failed.v1` | Video | Notification | → FAILED (reason code) |
| `video.video-details-changed.v1` | Video | services holding a copy of the video | A non-lifecycle attribute changed (thumbnail, title, description) |
| `video.video-deleted.v1` | Video | transcoder, thumbnailer, Engagement, Analytics, Notification | Deleted (tombstone) |

* Every Video event carries the full video state and its version. Consumers that keep a copy apply any of these events through the version guard, so their order across topics doesn't matter.
* Media Processing's result events carry the video ID, the version of `VideoUploaded` they respond to, and their result; only Video consumes them (ADR-0042).
* Editing a video's title and description is in scope (part of capability 4, the catalogue).
* Each service's exact subscriptions are decided with its design; the consumer column is indicative.

Open (separate decisions): the field list of the video state message; failure reason codes; whether creating an upload session publishes anything (currently no consumer needs it); partition counts and retention per topic.

### Consequences

* Good, because consumers' copies stay current with one extra topic.
* Good, because transition events remain specific facts that consumers like Notification can react to.
* Good, because new attributes don't need new topics.
* Bad, because `video-details-changed` doesn't say which attribute changed; consumers that care must compare with their copy (a list of changed fields could be added later as a non-breaking change).
* Neutral, because Video publishes an event on every version change, so consumers never see a version gap they can't explain.

## Pros and Cons of the Options

### Transition events plus `video-details-changed`

* Good, because it keeps copies current with one extra topic.
* Bad, because the changed attribute isn't explicit.

### One event per attribute

* Good, because intent is precise and consumers can ignore what they don't need.
* Bad, because topics multiply as fields are added, and full-state events make the extra types add little.

### Attribute changes not published

* Good, because it's the simplest.
* Bad, because copies go stale (e.g. a late thumbnail never reaches anyone), and consumers can't call Video (ADR-0026).

### Single `video-changed` state stream

* Good, because it's simple for consumers that hold copies.
* Bad, because it gives up per-event-type topics (ADR-0031), and consumers must infer transitions themselves.
