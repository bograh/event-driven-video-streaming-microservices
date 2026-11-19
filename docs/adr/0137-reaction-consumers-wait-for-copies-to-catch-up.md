---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Reaction consumers start after the service's copies catch up; a missing entity at run time is a transient error

## Context and Problem Statement

Notification's reaction consumers need its user copy, for example the owner's email for a `video-ready` email. At startup, or when a copy lags, the entity may not be there yet. What happens?

## Considered Options

* A startup barrier, plus retry and dead-letter at run time
* Retry and dead-letter only
* Treat it as a failed precondition and skip

## Decision Outcome

Chosen option: "A startup barrier, plus retry and dead-letter". Bernard accepted the recommendation.

* At startup, the service records the end offsets of the state topics its copies read. Its reaction consumers start only when the copy consumers have reached them.
* After that, a missing entity is a transient error (ADR-0036): blocking retries, then the DLT, from which it can be replayed (ADR-0056).
* An entity with a tombstone (ADR-0127) is not missing: the event fails its precondition and is dropped (ADR-0032).
* The barrier lives in the Go messaging library, so Engagement's equivalent in Java follows the same rule.

### Consequences

* Good, because a cold start or a rebuilt copy doesn't flood the DLT
* Good, because it teaches the catch-up pattern for copy-keeping services
* Bad, because startup is slower while copies load, and readiness must reflect it
