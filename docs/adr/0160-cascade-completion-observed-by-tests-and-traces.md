---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The cascade's completion is observed by the end-to-end test and by tracing, not by events

## Context and Problem Statement

The cascade is a choreography with no coordinator (ADR-0042, ADR-0066), so nothing says when a user's erasure has finished everywhere. How is completion observed?

## Considered Options

* The end-to-end test polls each service, and one trace spans the cascade
* Each service publishes a `user-data-erased` fact, and Operations collects them

## Decision Outcome

Chosen option: "The test polls, and the trace spans it". Bernard accepted the recommendation.

The cascade end-to-end test polls each service's API until the user's data is gone, with a time limit. Trace context flows through the outbox (ADR-0068), so one trace in Tempo shows every service's part.

### Consequences

* Good, because no service publishes extra events
* Bad, because in production, completion can only be inferred from traces, not proven per user
