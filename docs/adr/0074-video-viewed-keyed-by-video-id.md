---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Exception: `engagement.video-viewed.v1` is keyed by video ID

## Context and Problem Statement

ADR-0033 makes the entity ID the default partition key and requires an ADR for exceptions. A view's own identity is its playback session (ADR-0052, ADR-0053), so the default key would be the playback-session ID. ADR-0052 keyed `video-viewed` by video ID and incorrectly described that as following ADR-0033. Which key does `video-viewed` use?

## Decision Drivers

* Analytics aggregates per video, in memory, per partition, before batched writes (ADR-0023, ADR-0035)
* No ordering between views is needed
* Hot partitions for popular videos

## Considered Options

* Video ID (an exception to ADR-0033)
* Playback-session ID (the default)

## Decision Outcome

Chosen option: "Video ID". All views of a video land on one partition, so each Analytics instance aggregates a video's views in one place and writes one increment per video per batch. This corrects ADR-0052's description; ADR-0052's decision is otherwise unchanged.

### Consequences

* Good, because per-video aggregation is efficient: one increment per video per batch from one instance.
* Bad, because a very popular video concentrates its views on one partition (acceptable at this scale).
* Neutral, because Analytics' writes stay additive either way (ADR-0033).

## Pros and Cons of the Options

### Video ID

* Good, because aggregation per video is local to one partition.
* Bad, because popular videos create hot partitions.

### Playback-session ID

* Good, because load is spread evenly.
* Bad, because every instance holds partial counts for every video, so there are more, smaller writes.
