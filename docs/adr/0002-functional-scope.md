---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Functional scope of the platform

## Context and Problem Statement

A "video streaming backend" can include many capabilities. We need to fix which ones are in scope.

## Considered Options

1. Video upload / ingest
2. Transcoding to streamable formats
3. Thumbnail / preview generation
4. Video metadata / catalog with a processing status lifecycle
5. Playback (manifests and segments, possibly via a CDN and signed URLs)
6. Users and authentication
7. Notifications (processing complete or failed)
8. Engagement (views, likes, comments)
9. Analytics / view counting from an event stream

## Decision Outcome

Chosen option: all of capabilities 1–9 are in scope.

### Consequences

* Good, because it gives broad coverage of event-driven patterns: fan-out, async pipelines, event-sourced counters and notifications
* Bad, because the scope is too large for a single spec and build cycle, so it must be delivered in phases (see ADR-0003)
