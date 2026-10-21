---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Choreographed video pipeline, with Video as the sole owner of video lifecycle state

## Context and Problem Statement

A video moves through upload, transcoding and readiness, and several services care about its state: Media Processing, Engagement, Notification and Analytics. Services communicate asynchronously (ADR-0026), one topic per event type (ADR-0031). The version guard (ADR-0032) only orders events from one producer, so if consumers react to video events from more than one producer (Video's `VideoDeleted` and Media Processing's `TranscodingCompleted`), they cannot tell which happened first. For example, Notification could email "your video is ready" for a deleted video. We need to decide how the pipeline is coordinated and who may consume which events.

## Decision Drivers

* Correct behaviour when events from different producers about the same video arrive in any order
* One source of truth for video status
* Business rules for "playable" defined in one place
* Loose coupling, with no commands (ADR-0026's event-driven style)
* Avoid creating a "god service"

## Considered Options

* Pure choreography (any service consumes any event)
* Choreography, with Video as the sole owner of video lifecycle state
* Orchestration with commands (Video or an orchestrator drives each step)

## Decision Outcome

Chosen option: "Choreography, with Video as the sole owner of video lifecycle state". This was the recommended option, and it was accepted by the decision-maker.

1. **Video owns the lifecycle.** Video is the only service that decides and announces a video's status. Its state changes are published as its own events, carrying its per-entity version (ADR-0032) and the full state consumers need (ADR-0026), e.g. rendition and manifest locations on `VideoReady`.
2. **Media Processing reacts; it isn't commanded.** It consumes Video's events (e.g. `VideoUploaded`, `VideoDeleted`) and publishes the results of its work (e.g. `TranscodingCompleted`, `TranscodingFailed`).
3. **Only Video consumes Media Processing's results.** Video checks each result against its own state, using the version guard and precondition checks (e.g. it ignores a result for a deleted video). It then publishes its own event (e.g. `VideoReady`, `VideoProcessingFailed`) with the next version.
4. **Other services consume only Video's events about videos.** Engagement, Notification and Analytics never consume Media Processing's results.
5. **Limit:** this rule applies only to the video lifecycle. Other facts flow directly from their producer to their consumers (e.g. view events from Engagement to Analytics) and are not routed through Video.

Event names here are illustrative. The full event catalogue and its fields are a separate decision, as are stuck-job detection and who deletes S3 objects when a video is deleted.

### Justification

* It closes the ordering gap in ADR-0032: every video-state event that other services see has one producer and one version sequence.
* Video must consume Media Processing's results anyway, to show users their video's status, so this adds a re-publish, not a new consumer.
* "Playable" can later mean more than "transcoded" (visibility, thumbnails, moderation), and only Video changes when it does.
* Media Processing's result events have exactly one consumer, so their schemas can change by coordinating with one service.
* It remains choreography: Media Processing reacts to facts and never takes commands.

### Consequences

* Good, because video status has one source of truth and one version sequence
* Good, because consumers other than Video never have to reconcile events from different producers
* Good, because Video's state machine documents the pipeline
* Good, because adding pipeline steps changes Video and the new step's service only
* Bad, because there is an extra hop (consume, save with the outbox, publish), which adds a little latency
* Bad, because Video's events must carry everything downstream consumers need, so they are larger
* Bad, because Video holds the lifecycle logic, and the "video lifecycle only" limit must be enforced so that it doesn't become a god service
* Neutral, because no service actively drives the pipeline, so detecting stuck transcoding jobs needs its own decision

## Pros and Cons of the Options

### Pure choreography

* Good, because coupling is loosest and adding consumers is easy
* Bad, because status is spread across services, consumers must reconcile events from several producers, and the flow is only visible by tracing events

### Orchestration with commands

* Good, because control is explicit: timeouts, retries and compensating steps are easy to add
* Bad, because Media Processing becomes a worker for Video's commands, it needs request/reply over Kafka, and it moves away from the event-driven style
