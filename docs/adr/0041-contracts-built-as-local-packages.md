---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Protobuf contracts are built as local packages that services depend on

## Context and Problem Statement

Event payloads are Protobuf (ADR-0010), and Java and Go code is generated from the `.proto` files at build time (ADR-0011). Contracts live in their own directory and are consumed only through generated code, so they could later become versioned packages (ADR-0012). Java services build with standalone Maven projects (ADR-0040), and Go services with Go modules. We need to decide how a service's build gets the generated code.

## Decision Drivers

* Splitting the repository later should be mechanical (ADR-0012)
* Services never reach into other directories' sources
* Builds should work locally, in CI and in Docker
* Keep supporting decisions shallow

## Considered Options

* Contracts built as local packages
* Each service generates its own code from `contracts/proto`

## Decision Outcome

Chosen option: "Contracts built as local packages". The `contracts/` directory contains:

* `proto/`: the `.proto` files, the single source of truth, checked with `buf lint` and `buf breaking` (ADR-0011)
* a standalone **Maven project** that generates Java code from `proto/` and produces a jar. Java services declare it as a normal versioned dependency.
* a **Go module** containing the generated Go code. Go services require it, with a `replace` directive pointing to its local path.

The contracts are built before any service that depends on them, locally and in CI. Each service's Docker build gets the contract package through a multi-stage build that builds the contracts first.

The following are separate decisions: the code-generation tooling inside the contract builds, how contract packages are versioned, the Go module path, and the exact Docker and CI build layout.

### Consequences

* Good, because services consume contracts exactly as they would a published package, so splitting the repo later just means publishing these packages to a registry
* Good, because the generated code is produced in one place, so every service uses the same output for a contract version
* Good, because service builds don't reach into `contracts/proto` directly
* Bad, because there is a build order: contracts first, then services
* Bad, because each service's Docker build must build or fetch the contract packages, which complicates the Dockerfiles
* Bad, because the Go `replace` directive and the local Maven install are monorepo-only mechanisms that must be replaced when the repo is split
* Neutral, because a contract change rebuilds every service that depends on it, which path-filtered CI must account for (ADR-0012)

## Pros and Cons of the Options

### Each service generates its own code

* Good, because there is no build order, and each service controls its own generated code
* Bad, because builds reach outside the service's directory, Docker build contexts must include `contracts/`, and splitting later means switching approach
