---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Transcode timeouts scale with the source duration; 3 attempts; a 2-hour watchdog

## Context and Problem Statement

ADR-0044 left the per-job timeout, the maximum attempt count and the watchdog threshold and interval open. Short clips and long videos need very different encoding times.

## Decision Drivers

* A stuck job is detected quickly for short videos
* Long videos are not failed prematurely
* The watchdog catches only jobs that are truly stuck

## Considered Options

* A timeout that scales with duration
* Fixed values
* A fixed timeout with the watchdog derived from it

## Decision Outcome

Chosen option: "A timeout that scales with duration". Bernard accepted the recommendation.

* The per-attempt timeout is `max(10 min, 3 × source duration)`, using the duration that `ffprobe` reports before encoding. If ffprobe fails, the input is bad (`INVALID_INPUT`).
* There are at most **3 attempts**. The attempt counter is committed before each attempt (ADR-0044). At the maximum, the transcoder emits `TranscodingFailed` with `ATTEMPTS_EXHAUSTED`.
* Video's watchdog runs **every minute**. It fails videos that have been in PROCESSING for more than **2 hours** with `TIMED_OUT`.
* All values are configuration with these defaults. Upload limits (ADR-0101) keep sources small enough for 2 h to cover three attempts at local scale.

### Consequences

* Good, because short videos fail fast and long ones get proportional time
* Bad, because a very long source could exceed the 2-hour watchdog, so the watchdog threshold must be raised if upload limits grow
* Neutral, because a late success after the watchdog is still accepted (ADR-0044)

## Other options

Fixed values: simplest, but too long for clips and maybe too short for long sources. Derived watchdog: easy to reason about, but two settings must be kept in sync.
