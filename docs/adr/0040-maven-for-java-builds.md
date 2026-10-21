---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Maven builds the Spring Boot services and the gateway

## Context and Problem Statement

The Spring Boot services (Identity, Video, Engagement) and the gateway need a build tool. ADR-0012 requires each service to have its own standalone build, with no root build that services depend on, so the repository can be split later. Go services use Go modules.

## Decision Drivers

* Each service builds on its own (ADR-0012)
* Simplicity and convention over configuration
* Spring ecosystem support
* Keep supporting decisions shallow

## Considered Options

* Maven
* Gradle (Kotlin DSL), one standalone build per service
* Gradle multi-project build

## Decision Outcome

Chosen option: "Maven". Each Java service and the gateway has its own standalone `pom.xml`, with `spring-boot-starter-parent` (4.1.x, ADR-0039) as its parent and its own Maven Wrapper (`mvnw`). There is no aggregator or shared parent POM across services.

How generated Protobuf code reaches the Maven builds is a separate decision.

### Consequences

* Good, because Maven is declarative with a standard layout, and most Spring guides use it
* Good, because standalone POMs keep each service splittable
* Good, because the Maven Wrapper pins the Maven version per service, so no global install is needed
* Bad, because POMs are verbose, and customising the build is clunkier than in Gradle
* Bad, because Maven has no build cache by default, so builds are slower than Gradle's incremental builds
* Neutral, because shared dependency versions (beyond what Spring Boot manages) are repeated in each POM

## Pros and Cons of the Options

### Gradle (Kotlin DSL), standalone builds

* Good, because builds are faster and the build files are shorter and type-checked
* Bad, because the build logic is code, it is more to learn, and upgrades sometimes break things

### Gradle multi-project build

* Good, because everything can be built at once
* Bad, because it couples the service builds, which works against ADR-0012
