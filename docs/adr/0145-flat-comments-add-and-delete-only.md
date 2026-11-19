---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Comments are flat and can only be added or deleted

## Context and Problem Statement

ADR-0061 left comment editing and threading open (spec §13.2). Can comments be edited or replied to?

## Considered Options

* Flat; add and delete only
* Flat, plus editing
* One level of replies

## Decision Outcome

Chosen option: "Flat; add and delete only". Bernard accepted the recommendation.

Comments are a flat list per video, newest first. There's no editing and no replies, so `comment-added` and `comment-deleted` are the only comment events.

### Consequences

* Good, because the contract and the notification routing (ADR-0063) stay as they are
* Bad, because a typo can only be fixed by deleting and re-posting
