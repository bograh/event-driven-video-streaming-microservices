---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Small fixed rendition ladder (360p/720p/1080p, H.264 + AAC), capped at source resolution

## Context and Problem Statement

ADR-0045 chose HLS with fMP4 (CMAF) segments. Each upload must be transcoded into a set of quality levels (a rendition ladder) so the player can switch as bandwidth changes. Transcoding runs locally with FFmpeg on a laptop and stores its output in SeaweedFS, so transcode time and storage matter. Which renditions should Media Processing produce, and in which codecs?

## Decision Drivers

* Adaptive bitrate switching must be visible and testable
* Fast transcodes on a laptop, and modest storage
* Every client (SPA via hls.js, iOS, Android) can play the output
* The project is about events and Kafka, not about encoding research

## Considered Options

* Small fixed ladder: 360p, 720p, 1080p, capped at source resolution
* Fuller fixed ladder: 240p, 360p, 480p, 720p, 1080p, capped at source resolution
* Per-title (content-aware) ladder
* Single 720p rendition first, ladder later

## Decision Outcome

Chosen option: "Small fixed ladder". Media Processing produces up to three video renditions (360p, 720p, 1080p) in H.264 with AAC audio. Renditions above the source resolution are skipped, so a 720p upload produces 360p and 720p only. A source below 360p produces a single rendition at its own resolution, so every video gets at least one.

Codecs are H.264 and AAC only. Modern codecs (HEVC, AV1) aren't added: they encode much more slowly and aren't universally supported.

Out of scope (separate or implementation-level decisions): exact bitrates per rendition, segment duration and keyframe interval, frame-rate handling, and thumbnails.

### Consequences

* Good, because there are three FFmpeg outputs at most, which keeps transcodes quick on a laptop.
* Good, because H.264/AAC plays on every planned client.
* Good, because the player has enough levels for adaptive switching to be visible in tests.
* Good, because capping at the source avoids wasting storage on upscaled renditions.
* Bad, because the jumps between levels are larger than with a fuller ladder (no 480p step).
* Bad, because a fixed ladder over-serves simple content and under-serves complex content; per-title encoding fixes that but is out of scope.
* Neutral, because adding a rendition or a codec later only means re-transcoding; the HLS master playlist lists whatever renditions exist.

## Pros and Cons of the Options

### Small fixed ladder

* Good, because it's simple and fast and gives visible adaptive bitrate.
* Bad, because the gaps between levels are coarse.

### Fuller fixed ladder

* Good, because switching between levels is smoother.
* Bad, because it roughly doubles transcode time and storage locally.

### Per-title (content-aware) ladder

* Good, because bitrates and resolutions are tuned to each video's complexity, which is how large streaming services work.
* Bad, because it needs analysis encodes and a quality metric (e.g. VMAF), which makes it an encoding project in its own right that teaches nothing about events or Kafka.

### Single 720p rendition first

* Good, because it's the simplest pipeline.
* Bad, because there's no adaptive bitrate to see or test, so the main benefit of HLS goes unused.
