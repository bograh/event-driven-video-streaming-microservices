---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Playlists and segments are served through a read-only gateway route onto the storage output prefix

## Context and Problem Statement

Players fetch an HLS master playlist, then rendition playlists, then many short segments (ADR-0045). Playback is public for now, but the delivery design must allow per-video authorisation later (ADR-0048). The system uses a single origin behind the gateway (ADR-0021), and Video issues playback URLs (ADR-0013). How are playlists and segments delivered?

## Decision Drivers

* Keep the single origin (no CORS)
* Playlists and segments are cacheable, with a CDN possible in AWS later
* Per-video authorisation can be added later without a redesign
* Video should not be on the hot path for video bytes
* Storage should not be exposed publicly

## Considered Options

* Read-only gateway route onto the storage output prefix
* Straight from storage via a public-read bucket or prefix
* Pre-signed URLs with playlist rewriting by Video
* Video proxies the bytes

## Decision Outcome

Chosen option: "Read-only gateway route onto the storage output prefix", the recommendation accepted by the decision-maker.

* The gateway exposes `/media/{videoId}/**`, which streams objects from Media Processing's output prefix for that video (SeaweedFS locally, S3 in AWS). The route is GET/HEAD only and maps onto the output prefix only, so raw uploads and other keys can't be reached.
* Video's playback endpoint checks that the video is READY and returns `/media/{videoId}/master.m3u8`.
* Media Processing writes playlists with relative URIs, so renditions and segments resolve under the same route.
* Later: authorisation for private videos is added on this route, and CloudFront (with signed cookies for private videos) may sit in front of the same path in AWS.

### Justification

This keeps the single origin, keeps storage private, and gives one place to add authorisation and caching later. Spring Cloud Gateway streams responses reactively, so carrying bytes through it is acceptable at this scale, and a CDN removes that load in AWS.

### Consequences

* Good, because there is no CORS setup and no public bucket.
* Good, because static playlists and segments are cacheable.
* Good, because private-video authorisation and a CDN can be added on one path.
* Bad, because the gateway carries video bytes locally, which adds load and memory/connection pressure to it.
* Bad, because the route itself doesn't check READY: anyone who knows a video ID can fetch existing objects until they are deleted (ADR-0047). Acceptable while playback is public.
* Neutral, because cache headers (immutable segments, short-lived playlists) and range-request handling are implementation details.

## Pros and Cons of the Options

### Read-only gateway route

* Good, because it keeps the single origin and private storage.
* Good, because authorisation and a CDN can be added later on the same path.
* Bad, because the gateway carries the bytes until a CDN exists.

### Public-read bucket or prefix

* Good, because it's the simplest option and the gateway carries no bytes.
* Bad, because a second origin needs CORS and storage is publicly exposed.
* Bad, because authorisation later means switching to signed URLs or cookies, a redesign.

### Pre-signed URLs with playlist rewriting

* Good, because each request is authorised and expires.
* Bad, because playlists are dynamic and can't be cached long.
* Bad, because signed URLs can expire during a long video.
* Bad, because Video is on the hot path for every playlist request.

### Video proxies the bytes

* Good, because authorisation later is trivial.
* Bad, because Video becomes a bandwidth bottleneck and mixes catalogue logic with byte serving.
