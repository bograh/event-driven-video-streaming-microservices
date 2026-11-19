---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Reacting consumers also start from the earliest offset; side effects that only matter while fresh are skipped for old events

## Context and Problem Statement

ADR-0107 makes every consumer group start from the earliest offset and allows no override. ADR-0065 and spec §5.3 say a newly deployed *reacting* consumer starts from the latest offset, so that it doesn't react to old facts (for example, by sending old emails). The two rules contradict each other.

With `earliest`, Notification's first deploy would email every `video-ready` still in the 7-day retention. A replay from a dead-letter topic (ADR-0056) weeks later would also send a stale email. With `latest`, events published before a group's first deploy are skipped silently, which breaks the user-deletion cascade (ADR-0066). Which rule applies?

## Decision Drivers

* No event is silently skipped, including deletions published before a consumer first deploys
* Users don't get stale notifications on first deploys or after late replays
* One start-offset rule for every consumer group, in Java and Go

## Considered Options

* Earliest for every group, plus a freshness cutoff on side effects that only matter while fresh
* Earliest by default, with `latest` allowed for a group when an ADR justifies it
* Latest for reacting consumers, earliest for copy-keeping consumers

## Decision Outcome

Chosen option: "Earliest for every group, plus a freshness cutoff". Bernard accepted the recommendation.

* ADR-0107 stands: every consumer group, reacting or copy-keeping, starts from the earliest offset.
* A side effect that only makes sense soon after the event is skipped when the event is older than a cutoff. The event's age comes from its `occurred-at` header (ADR-0076). Each such side effect declares its own cutoff; the values are decided in the phase that builds it. Email (ADR-0027) is the first example.
* Durable effects still happen however old the event is. Examples are an inbox item, deleting data, or updating a count.
* A skipped side effect is not an error. It is logged and counted in metrics, and the record is processed normally (not dead-lettered).
* This supersedes the reacting-consumer start-offset rule in ADR-0065 and spec §5.3.

### Consequences

* Good, because nothing is skipped on first deploys or after offsets expire, so the deletion cascade sees every deletion still retained
* Good, because replays of old records don't send stale emails, which a start-offset rule alone couldn't prevent
* Bad, because every fresh-only side effect needs a cutoff value and a test for it
* Bad, because a new reacting group still reprocesses up to 7 days of events, as ADR-0107 already accepts

## Pros and Cons of the Options

### Earliest plus a freshness cutoff

* Good, because it handles first deploys and replays with one rule, and supersedes nothing in ADR-0107
* Bad, because the cutoff is per side effect, so it must be remembered in each consumer

### Earliest by default, latest by exception

* Good, because first deploys of an email consumer send nothing old
* Bad, because replays still send stale emails, and events from before the deploy are lost for that group

### Latest for reacting consumers

* Good, because it matches ADR-0065 as written
* Bad, because deletions published before a reacting consumer's first deploy are never handled
