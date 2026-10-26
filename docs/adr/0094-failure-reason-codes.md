---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# Failure events carry a reason enum and a detail text

## Context and Problem Statement

ADR-0044 and ADR-0050 require failure events (`TranscodingFailed`, `ThumbnailFailed`, `VideoProcessingFailed`) to carry a failure reason, but the format is undecided. Consumers such as Notification may need to branch on the reason, and people diagnosing a failure need detail.

## Decision Drivers

* Consumers can branch on the reason
* Humans can diagnose without reading logs
* Contracts stay easy to evolve (ADR-0011)

## Considered Options

* A Protobuf enum plus a free-text detail
* An enum only
* A free-text string only

## Decision Outcome

Chosen option: "A Protobuf enum plus a free-text detail". Bernard accepted the recommendation.

* `FailureReason` enum: `FAILURE_REASON_UNSPECIFIED`, `INVALID_INPUT` (not a video, or corrupt), `UNSUPPORTED_FORMAT`, `PROCESSING_ERROR` (the encoder failed), `ATTEMPTS_EXHAUSTED`, `TIMED_OUT` (Video's watchdog).
* A `detail` string for humans, e.g. the last line of FFmpeg's error output, truncated to 1,000 characters.
* New reasons are added as new enum values, which `buf breaking` accepts. Consumers treat unknown values as a generic failure.

### Consequences

* Good, because consumers branch on a stable value and people still see the cause
* Bad, because the detail text is unstructured and must never be parsed

## Other options

Enum only: smallest, but diagnosis needs logs. Free text: flexible, but consumers can't branch on it reliably.
