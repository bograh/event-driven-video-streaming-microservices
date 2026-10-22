---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# A new Go Operations service hosts the replay API

## Context and Problem Statement

ADR-0056 exposes DLT replay through a CLI and an API endpoint for an admin dashboard, sharing one Go component. Replay works across every service's dead-letter topics, so it doesn't naturally belong to any one business service. Which deployable hosts the replay API?

## Decision Drivers

* One replay implementation shared by the CLI and the API (ADR-0056)
* Keep privileged operations out of user-facing business services
* One place for the admin dashboard to call
* Keep operational complexity proportional to the project's scale

## Considered Options

* A new Go Operations service
* Each service hosts a replay endpoint for its own consumer groups
* The CLI runs as a sidecar or job triggered by the dashboard

## Decision Outcome

Chosen option: "A new Go Operations service", the recommendation accepted by the decision-maker.

* Operations is a supporting service written in Go. It imports the same replay component as the CLI, so their behaviour is identical.
* It is exposed through the gateway under `/admin/**`.
* It needs no database initially; the replay headers on redriven records are the audit trail (ADR-0056), unless a later decision adds more.
* Future admin features (e.g. consumer lag and DLT counts) belong here.
* This adds a supporting service to the services listed in ADR-0013. It owns no business capability and no business events.

Open (separate decisions): how admin access is authorised; what the admin dashboard is and where it lives; whether Operations reads Kafka metadata only or also needs its own storage later.

### Justification

Replay spans all services' DLTs, so a dedicated supporting service fits better than any business service. Go lets it reuse the replay component directly, and keeping it separate isolates the privileged surface.

### Consequences

* Good, because the CLI and the API share one implementation.
* Good, because privileged operations are isolated from user-facing services.
* Good, because the dashboard calls a single backend.
* Bad, because there is one more deployable to build, run and secure.
* Bad, because Operations needs broad Kafka access (read every DLT, write every redrive topic), which makes it a sensitive component.
* Neutral, because it has no business events of its own.

## Pros and Cons of the Options

### A new Go Operations service

* Good, because it reuses the Go component and isolates privileged operations.
* Bad, because it adds a deployable.

### Each service hosts its own replay endpoint

* Good, because ownership is local and there's no new service.
* Bad, because the Spring services would need a Java reimplementation, breaking ADR-0056's single implementation.
* Bad, because the dashboard would call six services.

### CLI as a sidecar or job

* Good, because each run is isolated.
* Bad, because it adds orchestration complexity for no clear gain at this scale.
