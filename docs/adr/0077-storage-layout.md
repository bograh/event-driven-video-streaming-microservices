---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Storage layout: an `uploads` bucket and a `media` bucket with per-deployable sub-prefixes

## Context and Problem Statement

Storage keys must be deterministic per video (ADR-0043). Each deployable deletes what it wrote under its own sub-prefix (ADR-0047, ADR-0051). The gateway's `/media/{videoId}/**` route must reach playback output but never raw uploads (ADR-0049). What is the storage layout?

## Decision Drivers

* Raw uploads unreachable through the playback route
* Deterministic keys and prefix-based deletion per owner
* Thumbnails served the same way as playlists

## Considered Options

* Separate `uploads` and `media` buckets, with per-deployable sub-prefixes in `media`
* One bucket with top-level prefixes

## Decision Outcome

Chosen option: "Separate `uploads` and `media` buckets".

| Bucket | Key | Writer / deleter |
|---|---|---|
| `uploads` | `{videoId}/source` | client via pre-signed PUT; Video deletes |
| `media` | `{videoId}/hls/master.m3u8`, `{videoId}/hls/{rendition}/…` | transcoder |
| `media` | `{videoId}/thumbnails/…` | thumbnailer |

The gateway maps `/media/{videoId}/**` to `media/{videoId}/**`, so thumbnails are served like playlists. The gateway has read-only access to the `media` bucket only.

### Consequences

* Good, because the bucket boundary makes raw uploads unreachable through playback.
* Good, because each deployable deletes its own prefix.
* Neutral, because bucket names are configuration and may get environment-specific names in AWS.

## Pros and Cons of the Options

### Separate buckets

* Good, because access can be granted per bucket.
* Bad, because there are two buckets to configure.

### One bucket

* Good, because there's one bucket.
* Bad, because route mapping alone keeps raw uploads private.
