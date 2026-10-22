---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Ready videos are publicly watchable now; owner-chosen visibility comes in a later phase

## Context and Problem Statement

Playback is in scope (ADR-0002), and Video issues playback URLs (ADR-0013). How playlists and segments are delivered depends on whether each segment request must be authorised per viewer. Who can watch a ready video?

## Decision Drivers

* Keep the first phases focused on the event flows rather than on access control for segments
* Delivery should be cacheable (a CDN may come later)
* Don't choose a delivery design that rules out per-video access control later
* Realism: real platforms let owners choose visibility

## Considered Options

* Public: anyone with the link can watch, no login
* Logged-in users only
* Owner-chosen visibility (public, unlisted, private) from the start
* Public now, with visibility added in a later phase

## Decision Outcome

Chosen option: "Public now, with visibility added in a later phase", the recommendation accepted by the decision-maker.

* In the first phases, any video in the READY state can be watched by anyone who has its playback URL, without logging in. Videos that aren't READY (including deleted ones) aren't playable.
* Uploading, deleting and engaging (likes, comments) still require authentication.
* Owner-chosen visibility (public, unlisted, private) is planned for a later phase. The playback delivery design must allow per-video authorisation to be added then without being replaced. A visibility change will probably be a Video event that other services react to; that is its own decision when the phase comes.

### Justification

Public playback keeps segment delivery simple and cacheable, so early phases can concentrate on the event-driven pipeline. Requiring the delivery design to leave room for authorisation avoids a dead end when visibility arrives.

### Consequences

* Good, because segment delivery needs no per-viewer authorisation for now.
* Good, because public content caches well on a future CDN.
* Bad, because anyone with a URL can watch any ready video until visibility is added; acceptable for a non-commercial learning project.
* Bad, because adding private videos later will need changes to Video, delivery, and possibly consumers such as Analytics.
* Neutral, because the next decision (playback delivery) is constrained to designs that can later authorise per video.

## Pros and Cons of the Options

### Public only

* Good, because it's the simplest delivery.
* Bad, because it doesn't plan for visibility, so the delivery design might rule it out.

### Logged-in users only

* Good, because it gives some access control.
* Bad, because every segment request must be tied to a session or token, which complicates delivery for little realism (any user can still watch anything).

### Owner-chosen visibility from the start

* Good, because it's the most realistic and adds an interesting event (`VideoVisibilityChanged`).
* Bad, because segment authorisation is needed from day one, which pulls focus from the event pipeline.

### Public now, visibility later

* Good, because delivery stays simple now while keeping the path to visibility open.
* Bad, because visibility work is deferred and must be revisited.
