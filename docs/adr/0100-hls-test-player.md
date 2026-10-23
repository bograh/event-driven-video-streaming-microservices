---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# A dev-only HLS test player served by the gateway

## Context and Problem Statement

Phase 1 needs a way to watch transcoded videos before the SPA exists (phase 6).

## Decision Drivers

* Same origin as `/media`, so no CORS configuration
* Never shipped outside development
* Easy to remove later

## Considered Options

* A static page served by the gateway under the dev profile
* A standalone file in `tools/`
* A page served by Video

## Decision Outcome

Chosen option: "A static page served by the gateway under the dev profile". Bernard accepted the recommendation.

* One HTML page using hls.js is served at `/dev/player?video={id}`, only when the gateway's dev profile is active, like the stub identity (§4.4). The same build-time test checks that both are off outside dev.
* It calls `GET /videos/{id}/playback` and plays the returned master playlist.
* The SPA replaces it in phase 6.

### Consequences

* Good, because it shares the origin and the dev-profile guard
* Bad, because the gateway carries a small dev-only static resource

## Other options

A standalone file: no gateway change, but it needs CORS on `/media`. Served by Video: couples a dev tool to a domain service.
