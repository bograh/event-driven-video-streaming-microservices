---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
supersedes: ADR-0036 and ADR-0054 (dead-letter topic naming only)
---

# One dead-letter topic per consumer group: `<topic>.<consumer-group>.dlt`

## Context and Problem Statement

ADR-0036 sends failed records to `<topic>.dlt`. Several topics have more than one consumer group: `video.video-uploaded.v1` is consumed by the transcoder and the thumbnailer (ADR-0050, ADR-0051), and others may follow. A single `<topic>.dlt` would mix their failures. Should dead-letter topics be separate for each consumer group?

## Decision Drivers

* Each consumer's owner can see, alert on and replay its own failures
* Replay must not redeliver to consumers that processed the record successfully
* Keep ADR-0036's blocking-retry design

## Considered Options

* One DLT per consumer group: `<topic>.<consumer-group>.dlt`
* One `<topic>.dlt` for all groups, with the consumer group in a header
* Per-group DLT plus a per-group retry topic

## Decision Outcome

Chosen option: "One DLT per consumer group".

* Dead-letter topics are named `<topic>.<consumer-group>.dlt`, e.g. `video.video-uploaded.v1.transcoder.dlt` and `video.video-uploaded.v1.thumbnailer.dlt`.
* Consumer group names are lowercase kebab-case and stable, because they appear in topic names.
* This supersedes only the DLT naming in ADR-0036. Failure classification, blocking retries and pausing on outages are unchanged, as are the DLT metadata headers (the consumer group is still recorded).

Open: how replay works (tooling, trigger, and where replayed records are delivered so that only the failing group sees them), DLT retention, and alerting.

### Consequences

* Good, because each DLT holds one consumer's failures and has a single owner.
* Good, because monitoring and alerting work per consumer without header filtering.
* Good, because replay can be scoped to one group.
* Bad, because there are more topics to create and manage (one per topic and consumer group).
* Neutral, because renaming a consumer group means a new DLT topic.

## Pros and Cons of the Options

### One DLT per consumer group

* Good, because failures, alerting and replay are isolated per consumer.
* Bad, because there are more topics.

### One `<topic>.dlt` with a header

* Good, because there are fewer topics and ADR-0036 stays as is.
* Bad, because owners must filter by header, and a careless replay to the original topic hits every consumer.

### Per-group DLT plus retry topic

* Good, because retries are non-blocking.
* Bad, because it reopens ADR-0036's blocking-retry decision for little gain.
