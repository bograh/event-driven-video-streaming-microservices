---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Media Processing outputs HLS with fMP4 (CMAF) segments

## Context and Problem Statement

Media Processing transcodes each upload into a format that players can stream at adaptive bitrates. Two clients have to play it: the web SPA now, and a mobile app (iOS and Android) later (ADR-0028). Which streaming output format should Media Processing produce?

## Decision Drivers

* One format plays on the SPA, iOS and Android without a third-party player on iOS
* FFmpeg can produce it directly
* Adding a second manifest format later shouldn't mean re-transcoding
* Keep the pipeline simple: one manifest format to generate, test and serve

## Considered Options

* HLS with fMP4 (CMAF) segments
* MPEG-DASH
* Both HLS and DASH manifests over shared CMAF segments
* HLS with MPEG-TS segments

## Decision Outcome

Chosen option: "HLS with fMP4 (CMAF) segments". HLS plays natively on iOS and Safari, through ExoPlayer/Media3 on Android, and through hls.js in other browsers, so it covers every planned client. fMP4 segments are the modern container: DASH uses the same one, so a DASH manifest could be added later over the same segments without re-transcoding.

Out of scope for this ADR (separate decisions): the rendition ladder, segment duration, codecs, thumbnails, encryption/DRM, and how segments are delivered to players.

### Consequences

* Good, because one output format serves the SPA and both mobile platforms.
* Good, because a future DASH manifest can reuse the same segments.
* Good, because FFmpeg's HLS muxer produces it directly (`-hls_segment_type fmp4`).
* Bad, because browsers other than Safari need hls.js (a JavaScript dependency in the SPA).
* Bad, because very old devices that only handle MPEG-TS segments aren't supported (not a target here).
* Neutral, because each video produces a master playlist, per-rendition playlists, init segments and media segments, all stored under the deterministic per-video output keys from ADR-0043.

## Pros and Cons of the Options

### HLS with fMP4 (CMAF) segments

* Good, because it's native on iOS/Safari and supported by Media3 and hls.js.
* Good, because the segments can be shared with DASH.
* Bad, because non-Safari browsers need hls.js.

### MPEG-DASH

* Good, because it's an open standard with good browser (dash.js) and Android support.
* Bad, because iOS has no native DASH support, so the planned mobile app would need a third-party player on iOS.

### Both HLS and DASH manifests over shared CMAF segments

* Good, because every player gets its native format, and it teaches both manifest formats.
* Bad, because there are two manifests to generate, test and serve with no real gain, since HLS already plays on every planned client.

### HLS with MPEG-TS segments

* Good, because it's the most widely compatible with older devices.
* Bad, because it's the older format: it can't share segments with DASH and has more container overhead.
