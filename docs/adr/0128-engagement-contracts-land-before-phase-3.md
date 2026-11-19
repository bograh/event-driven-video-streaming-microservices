---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Engagement's contracts and topics land in their own change before Notification consumes them

## Context and Problem Statement

Engagement owns its events (ADR-0013, ADR-0061): `comment-added`, `comment-deleted`, `video-liked` and `video-unliked`. Notification, built in phase 3, routes `comment-added` and `video-liked` to the inbox (ADR-0063). Engagement itself is built in phase 4. When do Engagement's contracts and topics land?

## Considered Options

* Early, in their own change, before Notification's consumers are built
* With the Engagement service in phase 4
* Written by phase 3 as part of Notification

## Decision Outcome

Chosen option: "Early, in their own change". Bernard accepted the recommendation.

* The four `engagement/v1` messages and their topics (with each Notification group's DLT and redrive topics) merge as a separate change at the start of phase 3, owned as Engagement's contract.
* Notification's comment and like consumers are built and tested in phase 3 against those contracts, with test-produced records.
* Phase 4 builds the Engagement service that publishes them. A change to the contracts after this follows the usual `buf breaking` rules (ADR-0011).

### Consequences

* Good, because Notification is built once, with all of its routing
* Good, because the producer still owns its contract
* Bad, because the contract is designed before the service that publishes it, so phase 4 may find a field it wants to change
