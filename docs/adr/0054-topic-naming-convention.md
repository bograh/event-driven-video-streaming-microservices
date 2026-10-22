---
status: accepted (DLT naming superseded by ADR-0055)
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Topic naming: `<owning-service>.<event>.v<major>`

## Context and Problem Statement

ADR-0031 chose one Kafka topic per event type and left naming open. Dead-letter topics are `<topic>.dlt` (ADR-0036). Protobuf contracts are checked with `buf breaking` in CI, so accidental breaking changes are blocked, but an intentional breaking change still needs a path. What naming convention do topics follow?

## Decision Drivers

* The owning (producing) service is obvious from the name (ADR-0042)
* A planned path for intentional breaking changes
* Conventional Kafka style that reads well in tooling
* No stuttering or needless segments

## Considered Options

* `<owning-service>.<event>.v<major>`
* `<owning-service>.<event>`
* `<domain>.<entity>.<event>`
* The event name as-is (e.g. `VideoUploaded`)

## Decision Outcome

Chosen option: "`<owning-service>.<event>.v<major>`".

* Lowercase kebab-case segments separated by dots. Examples: `video.video-uploaded.v1`, `media-processing.transcoding-completed.v1`, `media-processing.thumbnail-generated.v1`, `engagement.video-viewed.v1`.
* `<owning-service>` is the service that produces the event (each event type has exactly one producer).
* `<event>` is the Protobuf message name in kebab-case.
* `v<major>` starts at `v1`. An intentional breaking change publishes to `.v2` alongside `.v1` while consumers migrate; then `.v1` is retired. Non-breaking changes stay on the same topic.
* Dead-letter topics append `.dlt` (ADR-0036), e.g. `video.video-uploaded.v1.dlt`.
* No environment prefix: each environment has its own cluster.

Open (to be decided with the DLT replay design): `video.video-uploaded.v1` has several consumer groups (transcoder, thumbnailer and possibly others). A single `<topic>.dlt` would mix their failures, so whether DLT names include the consumer group needs a decision.

### Consequences

* Good, because ownership and version are visible in every topic name.
* Good, because intentional breaking changes have a planned migration path.
* Bad, because names are longer, and the service name repeats in some (e.g. `video.video-uploaded.v1`).
* Neutral, because dual-publishing to `.v1` and `.v2` during a migration is extra work, accepted as rare.

## Pros and Cons of the Options

### `<owning-service>.<event>.v<major>`

* Good, because it shows the owner and has a version escape hatch.
* Bad, because the names are longer.

### `<owning-service>.<event>`

* Good, because the names are shorter.
* Bad, because there's no planned path for a deliberate breaking change.

### `<domain>.<entity>.<event>`

* Good, because it allows wildcard subscriptions by entity.
* Bad, because names stutter, and nothing here needs wildcard subscriptions.

### Event name as-is

* Good, because it maps directly to the Protobuf message names.
* Bad, because there's no owner or namespace, and mixed case is unusual in Kafka tooling.
