---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# The gateway runs Spring Boot 4.0 with Spring Cloud 2025.1 until a Boot 4.1 release train is GA

## Context and Problem Statement

ADR-0039 chose Spring Boot 4.1.x and "the Spring Cloud release train that supports Boot 4.1" for the Spring services and the gateway. Today the only GA Spring Cloud train is 2025.1.4, which is built for Spring Boot 4.0.9. The train for Boot 4.1 (2026.0.0) is only at RC1. Spring Cloud Gateway (ADR-0016) is needed in phase 1. Which versions does the gateway use?

## Decision Drivers

* Supported, GA software at the edge
* Consistency with ADR-0039
* The gateway shares no code with other services (it does not use `libs/java/messaging`)

## Considered Options

* Boot 4.0.9 with Spring Cloud 2025.1.4 for the gateway only
* Boot 4.1.2 with Spring Cloud 2026.0.0-RC1
* Boot 4.1.2 with Spring Cloud 2025.1.4 and the compatibility verifier turned off

## Decision Outcome

Chosen option: "Boot 4.0.9 with Spring Cloud 2025.1.4 for the gateway only". Bernard accepted the recommendation.

* This amends ADR-0039 for the gateway only. Every other Spring service stays on Boot 4.1.x.
* The gateway uses `spring-cloud-starter-gateway-server-webflux` (reactive, so `/media` responses are streamed, ADR-0049).
* When Spring Cloud 2026.0 is GA, the gateway moves to Boot 4.1 and that train, and this ADR is superseded.

### Consequences

* Good, because the edge runs a GA, supported combination
* Bad, because one service lags a Boot minor version and must be upgraded later
* Neutral, because the gateway shares no libraries with the other services, so the gap does not leak
