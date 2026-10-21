---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Java 25, Spring Boot 4.1.x and Go 1.26

## Context and Problem Statement

Services are written in Spring Boot and Go (ADR-0014). We need a baseline of language and framework versions. As of this decision, Spring Boot 4.1.0 is the newest reported release line (4.0.x still supported; free support for 3.x has ended or is ending), Java 25 is the current long-term-support release, and Go 1.27 (August 2026) and Go 1.26 (February 2026) are the two supported Go releases.

## Decision Drivers

* Learn on current, supported versions
* Compatibility between Java, Spring Boot and Spring Cloud
* Keep supporting decisions shallow

## Considered Options

* Java 25 + Spring Boot 4.1.x + Go 1.27
* Java 21 + Spring Boot 4.1.x + Go 1.27
* Record only "latest", and pin exact versions when scaffolding
* Java 25 + Spring Boot 4.1.x + Go 1.26

## Decision Outcome

Chosen option: "Java 25 + Spring Boot 4.1.x + Go 1.26".

* **Spring services and the gateway:** Java 25, Spring Boot 4.1.x, and the Spring Cloud release train that supports Boot 4.1 (for Spring Cloud Gateway and Spring Cloud CircuitBreaker).
* **Go services:** Go 1.26, declared in each service's `go.mod`.

Exact patch versions are pinned when the services are scaffolded, after checking the official release pages.

### Consequences

* Good, because Java 25 and Spring Boot 4.1 are current, with virtual threads and recent JVM improvements
* Good, because all versions are supported at the time of this decision
* Bad, because Go 1.26 stops receiving security fixes when Go 1.28 is released (expected around February 2027), so an upgrade will be needed then (a new ADR)
* Bad, because Go 1.27 features (e.g. generic methods, `encoding/json/v2`) are not available
* Neutral, because some third-party libraries may lag behind Spring Boot 4.x and need to be checked when scaffolding

## Pros and Cons of the Options

### Java 25 + Spring Boot 4.1.x + Go 1.27

* Good, because everything is the newest release
* Bad, because the newest Go release may have less ecosystem testing

### Java 21 + Spring Boot 4.1.x + Go 1.27

* Good, because it is compatible with slightly more third-party libraries
* Bad, because it is the older LTS and lacks Java 25 features

### Pin later

* Good, because it is flexible
* Bad, because the spec is less precise
