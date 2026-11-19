---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The Operations replay API runs replays inside the request, capped at 1,000 records per call

## Context and Problem Statement

What does the Operations API include in phase 5, and does a replay run inside the request or as a background job?

## Considered Options

* Synchronous, capped per call
* Background jobs with a status endpoint

## Decision Outcome

Chosen option: "Synchronous, capped per call". Bernard accepted the recommendation.

* Endpoints: list DLT topics with record counts; browse a DLT's records by partition and offset; a dry run of a selection (ADR-0056); and a replay.
* A replay copies at most 1,000 records per call; a larger selection takes several calls.
* Replaying a record twice is harmless, because consumers are idempotent (ADR-0035). Operations keeps no database (ADR-0057).

### Consequences

* Good, because Operations stays stateless
* Bad, because a large replay needs several calls, and a request can run for a while
