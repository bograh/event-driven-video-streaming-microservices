---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# The video catalogue and counts are publicly readable

## Context and Problem Statement

Ready videos are publicly watchable (ADR-0048). Players and clients also need to read video details, and view, like and comment counts, from Video, Engagement and Analytics through the gateway. Do those reads require authentication?

## Decision Drivers

* Consistency with public playback
* Anonymous viewers must be able to see what they're watching

## Considered Options

* Publicly readable
* Authentication required

## Decision Outcome

Chosen option: "Publicly readable". Reading catalogue entries for READY videos, and reading view, like and comment counts and comments, needs no login. Videos that aren't READY are visible only to their owner. Writes (upload, edit, delete, like, comment) still require authentication. When owner-chosen visibility arrives (ADR-0048), these reads gain the same visibility rules as playback.

Clients read each service directly through the gateway (gateway → service calls are allowed by ADR-0026). Whether some reads are composed (e.g. a BFF endpoint for a video page) is decided with the SPA (phase 6).

### Consequences

* Good, because it's consistent with public playback and works for anonymous viewers.
* Bad, because public read endpoints need rate limiting eventually.
* Neutral, because visibility later applies to these reads too.

## Pros and Cons of the Options

### Publicly readable

* Good, because it matches public playback.
* Bad, because public endpoints can be scraped.

### Authentication required

* Good, because access is controlled.
* Bad, because anonymous viewers could watch a video but not see its title.
