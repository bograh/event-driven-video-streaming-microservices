---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# One JPEG poster thumbnail per video, taken at 10% of the duration

## Context and Problem Statement

ADR-0050 left the frame choice and the image size and format open.

## Decision Drivers

* A representative frame, skipping black intros
* Works in browsers and email (Notification, phase 3)
* One deterministic key (ADR-0043, ADR-0077)

## Considered Options

* One JPEG at 10% of the duration
* One WebP at 10% of the duration
* Three JPEG sizes

## Decision Outcome

Chosen option: "One JPEG at 10% of the duration". Bernard accepted the recommendation.

* The frame is taken at 10% of the duration, but no earlier than 1 s (or at 0 s if the video is shorter than 1 s).
* It is scaled to 1280 px wide with the aspect ratio kept, and never upscaled. JPEG quality 85.
* The key is `media/{videoId}/thumbnails/poster.jpg`, served through `/media` (ADR-0049, ADR-0077).

### Consequences

* Good, because it is one simple, widely supported image
* Bad, because there are no responsive sizes (they can be added later under new keys)

## Other options

WebP: smaller, but weaker email-client support. Three sizes: responsive, but more work for little gain now.
