---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# A provisioned messaging dashboard, and logs exported to Loki over OpenTelemetry

## Context and Problem Statement

Services export traces and metrics, but their logs don't reach Loki. What does phase 5 add for dashboards and logs?

## Considered Options

* A provisioned dashboard and log export
* A provisioned dashboard only
* Hand-built dashboards

## Decision Outcome

Chosen option: "A provisioned dashboard and log export". Bernard accepted the recommendation.

* One "messaging health" dashboard, provisioned from a file.
* Every service exports its JSON logs over OpenTelemetry to Loki, including replay audit lines (ADR-0164).
* Traces are sampled at 100% locally; sampling is decided in phase 7.

### Consequences

* Good, because logs, metrics and traces can be correlated in one place, and the dashboard is versioned
* Bad, because every service's logging setup changes
