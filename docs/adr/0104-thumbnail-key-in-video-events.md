---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Video's events expose the thumbnail key

## Context and Problem Statement

ADR-0050 left open whether Video exposes the thumbnail in its own events. Notification (phase 3) and the SPA (phase 6) will show thumbnails.

## Decision Drivers

* Consumers keep their own copy without calling Video (ADR-0026, ADR-0065)
* No hard-coded key layout in consumers

## Considered Options

* An optional `thumbnail_key` in `video-state`, `video-ready` and `video-details-changed`
* Not in events; consumers ask Video's API

## Decision Outcome

Chosen option: "An optional `thumbnail_key` in the events". Bernard accepted the recommendation.

* `thumbnail_key` is unset until a thumbnail exists. When `ThumbnailGenerated` arrives, Video records it, bumps the version and emits `video-details-changed` and `video-state` (§6.1).
* Consumers build the URL as `/media/{key}` from the key, e.g. `{videoId}/thumbnails/poster.jpg`.

### Consequences

* Good, because consumers have what they need in the event
* Bad, because the events grow by one field

## Other options

Asking Video's API: smaller events, but consumers must call Video or hard-code the layout.
