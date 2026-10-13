---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Asynchronous-only communication between services by default; synchronous calls are ADR-justified exceptions

## Context and Problem Statement

Services sometimes need data they do not own. For example, Notification needs a user's email address (owned by Identity) and a video's title (owned by Video). We need a policy for how services interact, which also determines where synchronous resilience patterns (ADR-0025) apply.

## Decision Drivers

* Decoupling: a service should keep working when another service is down
* Consistency with the event-driven architecture (ADR-0005)
* Flexibility for cases where async genuinely does not fit

## Considered Options

* Async-only between services (event-carried state transfer, local read models)
* Async by default, sync allowed for queries
* Case by case

## Decision Outcome

Chosen option: a combination of "Async-only" and "Case by case":

* **By default, services communicate only through Kafka.** A service that needs another service's data keeps a local, read-only copy built from that service's events (event-carried state transfer).
* **A synchronous call between services is an exception.** It is decided per interaction during event-flow design, and needs its own ADR saying why async does not work there and setting its timeouts, circuit breaker, retry policy and fallback.
* The protocol for synchronous calls (REST or gRPC) is decided when the first exception is accepted.

Under this policy, synchronous resilience patterns apply to: gateway → service calls, gateway (BFF) → Identity token and JWKS endpoints, and calls to infrastructure (PostgreSQL, S3/SeaweedFS, Redis, Kafka producers).

### Consequences

* Good, because services are decoupled at runtime, and a downstream outage does not cascade between services
* Good, because there is more hands-on practice with event-driven patterns: read models, event-carried state transfer, eventual consistency
* Bad, because data is duplicated across services, and read models are eventually consistent
* Bad, because more event types are needed (e.g. user and video lifecycle events purely to feed read models)
* Bad, because each read model must handle out-of-order, duplicate and missed events, and may need a way to rebuild

## Pros and Cons of the Options

### Async by default, sync allowed for queries

* Good, because there is less duplication, data is always fresh, and circuit breakers get more practice
* Bad, because it creates runtime coupling between services

### Case by case only

* Good, because it is maximally flexible
* Bad, because without a default the architecture drifts, and each interaction is debated from scratch
