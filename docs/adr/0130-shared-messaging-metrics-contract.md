---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Both messaging libraries emit one shared set of messaging metrics, added before phase 3

## Context and Problem Statement

The Java and Go messaging libraries (ADR-0073) handle retries, dead letters, partition pauses, breakers and the outbox, but emit no metrics for them. Phase 5 needs alerting on dead-letter growth, long pauses and outbox backlog. How are these metrics defined, and when are they added?

## Considered Options

* One shared contract, implemented in both libraries before phase 3
* The same contract, added in phase 5
* Each service defines its own metrics

## Decision Outcome

Chosen option: "One shared contract, before phase 3". Bernard accepted the recommendation.

* One document defines the metric names, types, units and labels, as ADR-0093 does for dead-letter headers. Both libraries implement it through OpenTelemetry (ADR-0068), so a dashboard or alert works for any service in either language.
* It covers at least: records processed, retried, dead-lettered and skipped (by reason); partitions paused and resumed; breaker state; and outbox backlog and publish age.
* The names and labels are fixed in the plan for this change, before phase 3 starts.

### Consequences

* Good, because every service built from phase 3 on gets the metrics with no extra work
* Good, because one alert rule covers every service
* Bad, because both libraries change before phase 3, which delays it
