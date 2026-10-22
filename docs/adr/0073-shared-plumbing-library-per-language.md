---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
supersedes: ADR-0012 (the "only contracts are shared" rule only)
---

# One internal plumbing library per language, shared by that language's services

## Context and Problem Statement

Every service needs the same messaging plumbing: the transactional outbox with relay and sweeper (ADR-0034), consumer handling with the version guard and idempotency helpers (ADR-0032, ADR-0035), error classification, retries, DLT and redrive routing, and pausing partitions (ADR-0036, ADR-0055, ADR-0056), record headers and trace propagation (ADR-0068, ADR-0076). ADR-0012 allows no shared code between services except the Protobuf contracts. Should this plumbing be duplicated in each service, or shared?

## Decision Drivers

* The patterns must behave identically across services, especially the subtle ones (outbox, classification, DLT metadata)
* Fix a bug once, not in every service
* Keep the repo splittable (ADR-0012)
* Java and Go can't share code with each other anyway

## Considered Options

* Duplicate the plumbing in every service
* One internal plumbing library per language

## Decision Outcome

Chosen option: "One internal plumbing library per language".

* **Java:** a standalone Maven project producing a jar, consumed by the Spring services as a normal versioned dependency, built the same way as the contracts jar (ADR-0041).
* **Go:** a Go module consumed by the Go services with a `replace` directive to its local path, the same way as the contracts module (ADR-0041).
* Both live under a top-level `libs/` directory (e.g. `libs/java/messaging`, `libs/go/messaging`), are built before the services that depend on them (locally, in Docker multi-stage builds and in CI), and have their own tests.
* The libraries contain **technical plumbing only**, never business logic or another service's domain types.
* This supersedes only ADR-0012's rule that contracts are the only shared code. Everything else in ADR-0012 stands: services never import each other's code, and each has its own build.

### Consequences

* Good, because the core patterns are implemented and tested once per language.
* Good, because services stay small and focused on their domain.
* Bad, because a library change can affect every service of that language, so CI must test all dependents when `libs/` changes (as for contracts, ADR-0071).
* Bad, because splitting the repo later means publishing the libraries as versioned packages.
* Neutral, because the Java and Go libraries implement the same behaviour twice; failure-scenario tests (ADR-0070) and the murmur2 test keep them consistent.

## Pros and Cons of the Options

### Duplicate per service

* Good, because services are fully independent.
* Bad, because the subtle patterns are reimplemented five times or more and drift apart.

### One library per language

* Good, because the patterns are implemented once per language.
* Bad, because changes have a wider blast radius, and splitting needs publishing.
