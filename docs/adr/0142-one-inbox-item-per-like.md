---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Each like creates its own inbox item

## Context and Problem Statement

`video-liked` goes to the owner's inbox (ADR-0063). A popular video creates many items. Are likes grouped? (Like batching was deferred to phase 3 by spec §13.2.)

## Considered Options

* One item per like
* Merge unread likes into one item per video
* Defer to phase 4

## Decision Outcome

Chosen option: "One item per like". Bernard accepted the recommendation.

Each `video-liked` creates an item, unique on (source event ID, recipient) like every other item. Grouping can be added later without a contract change, because items store a type and parameters (ADR-0138).

### Consequences

* Good, because likes use the same duplicate check as everything else
* Bad, because popular videos create noisy inboxes
