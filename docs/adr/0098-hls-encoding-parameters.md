---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# HLS encoding: 6-second fMP4 segments, 2-second keyframes, a fixed bitrate ladder

## Context and Problem Statement

ADR-0045 chose HLS with fMP4 segments and a 360p/720p/1080p ladder capped at the source resolution. Segment duration, keyframe interval and bitrates were left open.

## Decision Drivers

* Renditions must switch cleanly at segment boundaries
* Follow common authoring guidance
* Encode quickly on a laptop

## Considered Options

* 6-second segments with 2-second keyframes
* 4-second segments with 2-second keyframes
* Constant quality (CRF) with max-rate caps

## Decision Outcome

Chosen option: "6-second segments with 2-second keyframes". Bernard accepted the recommendation.

* Segments are 6 s fMP4 (`hls_segment_type fmp4`). Keyframes come every 2 s, with scene-cut keyframes disabled, so segment boundaries line up across renditions. Playlists are VOD with relative URIs (ADR-0049).
* H.264 High profile, x264 preset `veryfast`:

  | Rendition | Video | Max rate |
  |---|---|---|
  | 360p | 800 kbps | 856 kbps |
  | 720p | 2,800 kbps | 2,996 kbps |
  | 1080p | 5,000 kbps | 5,350 kbps |

  The buffer is 2 × the max rate.
* Audio is AAC-LC, 128 kbps, stereo, 48 kHz, in every rendition. A source without audio produces video-only renditions.
* The ladder is capped at the source height, and a source below 360p gets one rendition at its own size (ADR-0045).

### Consequences

* Good, because the settings follow Apple's authoring guidance and switch cleanly
* Bad, because fixed bitrates waste bits on simple content (content-aware encoding stays a later topic)

## Other options

4-second segments: faster start, but more segments and requests. CRF: better quality per bit, but sizes are unpredictable and it is not a classic ladder.
