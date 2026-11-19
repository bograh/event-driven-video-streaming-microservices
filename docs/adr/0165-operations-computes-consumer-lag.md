---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Operations computes consumer lag and DLT counts and exports them as metrics

## Context and Problem Statement

Where does consumer-lag data come from? (Deferred to phase 5 by spec §13.2.)

## Considered Options

* Operations computes it with the Kafka admin client
* A `kafka-exporter` container
* Each consumer reports its own lag

## Decision Outcome

Chosen option: "Operations computes it". Bernard accepted the recommendation.

Operations periodically compares each group's committed offsets with the end offsets, and counts records in each DLT, using the Kafka admin client. It exports both over OpenTelemetry (ADR-0068). Analytics' committed offsets trail its Postgres offsets by up to one flush (ADR-0153), which is accepted.

### Consequences

* Good, because a consumer that is down still shows lag, and ADR-0057 already gives Operations this job
* Bad, because Operations has a periodic job to run and test
