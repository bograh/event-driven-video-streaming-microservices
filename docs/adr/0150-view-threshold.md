---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# A playback counts as a view after 30 seconds or half the video, whichever is shorter

## Context and Problem Statement

The player reports a view once per playback session (ADR-0052). When does it report? (Deferred to phase 4 by spec §13.2.)

## Considered Options

* The shorter of 30 seconds and half the video's length
* A fixed 30 seconds
* On play start

## Decision Outcome

Chosen option: "The shorter of 30 seconds and half the video's length". Bernard accepted the recommendation.

The threshold is measured in time actually played. The dev HLS test player (ADR-0100) implements it, so the end-to-end test can exercise views.

### Consequences

* Good, because short clips can be counted, and a long video needs real watching
* Bad, because the rule lives in the client, so any client can report early (rate limiting is a separate decision)
