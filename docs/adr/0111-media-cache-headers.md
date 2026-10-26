---
status: accepted
date: 2026-10-26
decision-makers: Bernard Ograh
---

# `/media` sends no-cache for playlists and a one-hour max-age for everything else

## Context and Problem Statement

ADR-0049 serves playlists, segments and thumbnails through the gateway's `/media` route and leaves cache headers to the implementation. A redo overwrites the same deterministic keys (ADR-0043). What caching headers does the route send?

## Considered Options

* Playlists `no-cache`, everything else `public, max-age=3600`
* Segments `immutable` for a year
* No `Cache-Control`

## Decision Outcome

Chosen option: "Playlists `no-cache`, everything else `public, max-age=3600`". Bernard accepted the recommendation.

* `.m3u8` objects: `Cache-Control: no-cache`, so they're always revalidated.
* Every other object (init segments, media segments, the poster): `Cache-Control: public, max-age=3600`.
* The route always passes `ETag` and `Last-Modified` through, and answers `If-None-Match` / `If-Modified-Since` with `304` when storage does.

### Consequences

* Good, because revalidation is cheap with ETags, and segments are cached for a typical viewing session
* Good, because an overwritten object is picked up within an hour
* Bad, because a deleted video's bytes may stay in a browser cache for up to an hour (acceptable while playback is public, ADR-0048)
* Neutral, because the CDN policy is decided with the AWS phase

## Other options

* **Immutable for a year:** the most cache-friendly, but a redo that overwrites a segment could leave browsers mixing old and new bytes.
* **No `Cache-Control`:** defers the choice, but browsers then guess with heuristics.
