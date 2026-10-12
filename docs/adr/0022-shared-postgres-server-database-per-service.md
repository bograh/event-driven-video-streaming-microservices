---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Shared PostgreSQL server with a separate logical database per service

## Context and Problem Statement

Each service must own its data (ADR-0013), but running one database server per service locally is heavy. We need to decide how data ownership is enforced, and on what engine.

## Decision Drivers

* Strict data ownership: no cross-service queries or joins
* Light enough for local Docker Compose
* Each service can later move to its own server without code changes

## Considered Options

* One database server per service
* Shared server, with a logical database and credentials per service
* Mixed (shared by default, a dedicated store where a different engine is needed)
* Shared database with shared tables

## Decision Outcome

Chosen option: "Shared server, with a logical database and credentials per service", using **PostgreSQL**.

* One PostgreSQL server
* Each service that needs persistence gets its own logical database (e.g. `identity`, `video`, `engagement`) and its own database user, which can only access that database
* Services never read another service's data directly. They learn about other services' data only through events or APIs.
* Connection details are per-service configuration, so moving a service to its own server is a configuration change

Which services need persistent storage, and whether any service needs a different kind of store, are decided per service.

### Consequences

* Good, because ownership is enforced by database permissions, not just convention
* Good, because there is a single database container locally
* Good, because there is a clear path to per-service servers later (e.g. separate RDS instances)
* Bad, because there is a shared point of failure and shared resources, so one service's heavy load affects the others
* Bad, because every service is tied to the same PostgreSQL major version

## Pros and Cons of the Options

### Server per service

* Good, because it gives the strongest isolation and a free choice of engine
* Bad, because it is heavy locally, with up to six database containers

### Mixed

* Good, because it gives the best-fit engine where needed
* Neutral: still possible later for a specific service through a new ADR

### Shared tables

* Bad, because it couples services through the schema (anti-pattern)
