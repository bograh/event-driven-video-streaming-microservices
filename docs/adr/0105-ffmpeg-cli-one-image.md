---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Media Processing runs the FFmpeg CLI and ships one image

## Context and Problem Statement

Media Processing (ADR-0051) needs FFmpeg for probing, transcoding and frame extraction. ADR-0051 left open whether the two binaries ship as one image or two.

## Decision Drivers

* Cancellation on revoke and timeout (ADR-0043, ADR-0095)
* Simple builds
* A crash in FFmpeg must not crash the consumer

## Considered Options

* Run the CLI, in one image
* Run the CLI, in two images
* libav bindings (cgo)

## Decision Outcome

Chosen option: "Run the CLI, in one image". Bernard accepted the recommendation.

* Go runs `ffprobe` (JSON output) and `ffmpeg` with `exec.CommandContext`, so a cancelled context kills the process. stderr is kept for the failure detail (ADR-0094).
* A bulkhead (a semaphore) limits concurrent FFmpeg processes per deployable (§8). The default is 1.
* One Debian-slim image contains ffmpeg and both binaries. The transcoder and thumbnailer containers run different commands.
* Encoding happens in a temporary directory, and the outputs are then uploaded under the deterministic keys.

### Consequences

* Good, because a crash is isolated to a child process, cancellation is easy and builds need no cgo
* Bad, because there is process start-up overhead and output must be parsed

## Other options

Two images: cleaner each, but more build config. Bindings: in-process control, but cgo and crash coupling.
