---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Grafana alert rules, provisioned from files, email alerts to Mailpit

## Context and Problem Statement

How are alerts raised? (Deferred to phase 5 by spec §13.2.)

## Considered Options

* Grafana alert rules provisioned from files, notifying by email
* Dashboards only

## Decision Outcome

Chosen option: "Grafana alert rules, notifying by email". Bernard accepted the recommendation.

Rules are provisioned from files in the LGTM container (ADR-0068) and send email to Mailpit (ADR-0030) locally. They cover DLT growth, a partition paused too long, consumer lag and outbox backlog, using the shared metrics (ADR-0130) and the lag metrics (ADR-0165). Thresholds are set in the phase 5 plan.

### Consequences

* Good, because alerts are versioned with the code and need no new containers
* Bad, because the AWS alerting target is still a phase 7 decision
