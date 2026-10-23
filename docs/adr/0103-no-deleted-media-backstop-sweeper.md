---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# No periodic backstop sweeper for deleted videos' media

## Context and Problem Statement

ADR-0047 left open whether a periodic sweeper should also delete media objects of deleted videos, in case the event-driven deletion is missed.

## Decision Drivers

* One deletion mechanism
* Failures stay visible

## Considered Options

* Rely on `VideoDeleted`, retries, DLT and redrive
* A daily sweeper over the tombstones

## Decision Outcome

Chosen option: "Rely on `VideoDeleted`, retries, DLT and redrive". Bernard accepted the recommendation.

A stuck deletion shows up in the transcoder's or thumbnailer's DLT and can be redriven (ADR-0056). A backstop, such as S3 lifecycle rules or a job, can be added in AWS (phase 7).

### Consequences

* Good, because there is one mechanism and failures are visible
* Bad, because a deletion that is dead-lettered and never redriven leaves objects behind

## Other options

A daily sweeper: defence in depth, but it duplicates the event path.
