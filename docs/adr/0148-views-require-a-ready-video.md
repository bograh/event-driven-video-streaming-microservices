---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# A view report is accepted only for a READY video in Engagement's copy

## Context and Problem Statement

ADR-0052 left open whether Engagement checks the video before accepting a view report. Does it?

## Considered Options

* Require READY in the copy, else 404
* Reject only known-deleted videos
* Accept any ID

## Decision Outcome

Chosen option: "Require READY, else 404". Bernard accepted the recommendation.

The same precondition as likes and comments (ADR-0061): the video must be in Engagement's copy, READY and not deleted. Otherwise the report gets 404 and nothing is published.

### Consequences

* Good, because unknown or deleted IDs never reach Analytics
* Bad, because if the copy lags, the first views of a brand-new video can be rejected
