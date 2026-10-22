---
status: accepted (shared-code rule superseded by ADR-0073)
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Monorepo, structured so it can be split later

## Context and Problem Statement

The system has several Spring Boot and Go services, shared Protobuf contracts (ADR-0010, ADR-0011), Docker Compose setup and docs. We need to decide how the code is organised into repositories.

## Decision Drivers

* One developer: keep overhead low
* Contract changes should be atomic with their producers and consumers
* It must be possible to split the repo later if needed

## Considered Options

* Monorepo
* Polyrepo (one repo per service plus a versioned contracts repo)

## Decision Outcome

Chosen option: "Monorepo" (this repository), with these rules so it can be split later:

* Each service lives in its own top-level directory with its own build (its own Gradle/Maven build or Go module), Dockerfile and config. There is no single root build that services depend on.
* Services never import another service's source code. The only shared code is the Protobuf contracts and the code generated from them.
* Contracts live in their own directory and are consumed only through the generated code, so they could later become a versioned package.
* CI runs per service using path filters.

### Consequences

* Good, because there is no cross-repo release or version management
* Good, because one PR can change a contract and all affected services
* Good, because splitting later is mechanical: move a directory and publish the contracts as packages
* Bad, because nothing physically stops coupling, so the rules above must be followed deliberately
* Bad, because CI must be path-aware so that every change does not rebuild everything

## Pros and Cons of the Options

### Polyrepo

* Good, because boundaries are enforced physically and it mirrors large-organisation practice
* Bad, because every contract change needs publishing and version bumps across repos, which is heavy overhead for one developer
