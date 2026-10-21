---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Resilience4j (used directly) in the Spring services and failsafe-go in the Go services

## Context and Problem Statement

Circuit breakers, timeouts, retries with backoff and jitter, bulkheads, and fallbacks are in scope (ADR-0025). Consumers pause their partitions while a dependency's circuit breaker is open, and resume when it closes (ADR-0036), so they need to be notified of breaker state changes. Spring Cloud Gateway's `CircuitBreaker` filter runs on Spring Cloud CircuitBreaker with Resilience4j, so the gateway uses Resilience4j regardless. We need resilience libraries for the Spring Boot services (Identity, Video, Engagement) and the Go services (Media Processing, Notification, Analytics).

## Decision Drivers

* Cover every in-scope pattern: circuit breaker, timeout, retry, bulkhead, fallback
* Breaker state-change events, for pause and resume (ADR-0036)
* Metrics for observability
* The same ideas and similar vocabulary in both languages
* Keep supporting tooling simple (shallow decision)

## Considered Options

* Resilience4j used directly in Spring, and failsafe-go in Go
* The Spring Cloud CircuitBreaker abstraction in Spring, and failsafe-go in Go
* Resilience4j in Spring, and sony/gobreaker plus hand-written retries and timeouts in Go

## Decision Outcome

Chosen option: "Resilience4j used directly in Spring, and failsafe-go in Go".

* **Spring services:** Resilience4j through its Spring Boot integration: annotations (`@CircuitBreaker`, `@Retry`, `@Bulkhead`, `@TimeLimiter`) or the functional decorators. Breaker events are used for pause and resume, and metrics are exported through Micrometer.
* **Go services:** failsafe-go policies (circuit breaker, retry with backoff and jitter, timeout, bulkhead, fallback), combined per dependency. Breaker state-change listeners are used for pause and resume.
* **Gateway:** Spring Cloud CircuitBreaker backed by Resilience4j, as required by Spring Cloud Gateway's `CircuitBreaker` filter.

The following are separate decisions: thresholds, timeouts, retry counts and backoff values for each dependency, and which dependencies get which policies.

### Consequences

* Good, because every in-scope pattern is covered in both languages
* Good, because both libraries expose breaker state changes, which ADR-0036 needs
* Good, because the vocabulary is similar in both languages (policies combined around a call)
* Good, because the gateway and the Spring services share the same underlying library
* Bad, because there are two libraries with different configuration styles (Spring properties and annotations vs Go code)
* Neutral, because the Spring services don't use the Spring Cloud CircuitBreaker abstraction, so swapping the implementation would mean code changes

## Pros and Cons of the Options

### Spring Cloud CircuitBreaker abstraction

* Good, because the services use the same abstraction as the gateway, and the implementation can be swapped
* Bad, because it mainly covers circuit breakers and time limits, so retries, bulkheads and state-change events still need Resilience4j directly

### gobreaker plus hand-written policies

* Good, because hand-writing retries, timeouts and bulkheads teaches how they work inside
* Bad, because it is more code to write and test, and less consistent with the Spring side
