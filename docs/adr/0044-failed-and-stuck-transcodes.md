---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Failed and stuck transcodes: Media Processing protects itself, Video runs a watchdog, and late successes are accepted

## Context and Problem Statement

ADR-0043 redoes jobs after crashes, but three cases remain:

1. **Bad input** (corrupt file, unsupported codec): FFmpeg fails every time. This is a business outcome that Video must hear about, not something to dead-letter.
2. **Crash loop**: a file that crashes the instance (e.g. out of memory) is redelivered after each crash and kills the next instance too, so its partition never makes progress.
3. **No result ever**: if `VideoUploaded` is dead-lettered or a bug drops the job, Media Processing never responds. With choreography (ADR-0042) nothing is waiting, so the video stays in PROCESSING forever.

## Decision Drivers

* Every uploaded video eventually reaches a final user-visible outcome
* Bad inputs and crash loops are detected quickly, without killing instances repeatedly
* Business failures are reported to Video, not hidden in a dead-letter topic
* Don't throw away work that actually succeeded

## Considered Options

* Media Processing protects itself (timeouts, attempt counter)
* Media Processing protects itself, plus a watchdog in Video
* Only a watchdog in Video

## Decision Outcome

Chosen option: "Media Processing protects itself, plus a watchdog in Video". Late successes are accepted.

**In Media Processing:**

* Each job has a timeout. A job that exceeds it counts as a failed attempt.
* Bad inputs (failures that will repeat) emit `TranscodingFailed` straight away, with a failure reason. They are not dead-lettered.
* The job row has an **attempt counter**, incremented and committed **before** work starts, so attempts that end in a crash are counted too. When the counter reaches the maximum, Media Processing emits `TranscodingFailed` instead of starting another attempt.

**In Video:**

* A **watchdog** sweeper finds videos that have been in PROCESSING longer than a threshold. It marks them failed with a "timed out" reason and emits `VideoProcessingFailed` (with the next version, through the outbox).

**Late results:**

* If `TranscodingCompleted` arrives for a video that is failed (whatever the reason) and not deleted, Video **accepts it**: it moves the video to ready and emits `VideoReady` with the next version. A success result means the renditions exist, so the work is not thrown away.
* Results for deleted videos are still rejected under the precondition check (ADR-0032, ADR-0042).

The following are separate decisions: the job timeout, the maximum attempt count, the watchdog threshold and interval, and the failure reason codes.

### Consequences

* Good, because every video eventually reaches a final user-visible state (ready or failed), even if Media Processing never responds
* Good, because bad inputs fail fast, and crash loops stop after a bounded number of attempts instead of killing instances forever
* Good, because completed work is never wasted by a watchdog timeout
* Bad, because "failed" is not a final state: consumers (Engagement, Notification, Analytics) must handle a failed video becoming ready
* Bad, because a user may receive a "processing failed" notification followed by a "ready" notification
* Bad, because the watchdog threshold must exceed the longest realistic transcode (including retries), or videos are failed too early and then recovered
* Neutral, because the attempt counter adds a database write before each attempt

## Pros and Cons of the Options

### Media Processing protects itself only

* Good, because failures are detected where they happen
* Bad, because a video whose event never reaches Media Processing stays in PROCESSING forever

### Only a watchdog in Video

* Good, because it is simpler in Media Processing
* Bad, because bad inputs and crash loops are only detected after the full timeout, and a crash loop keeps killing instances until then

### Late-result rule: reject (failed is final)

* Good, because the state machine is simpler, and users never see a contradiction
* Bad, because successful work is wasted, and the renditions it wrote to S3 are orphaned and must be cleaned up
