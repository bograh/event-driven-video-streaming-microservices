---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Spring Cloud Gateway at the edge

## Context and Problem Statement

Clients need a way to reach six services (ADR-0013). Cross-cutting concerns such as routing, CORS, rate limiting, request IDs and possibly token validation need a home.

## Considered Options

* No gateway (clients call services directly)
* Spring Cloud Gateway
* Off-the-shelf proxy (Envoy, Traefik, Kong)
* A custom gateway written in Go

## Decision Outcome

Chosen option: "Spring Cloud Gateway". It runs as its own Spring Boot application and is the single entry point for client traffic.

The following are separate decisions: whether downstream services also validate tokens, whether the gateway acts as a BFF (OAuth2 client holding tokens server-side), and its exact responsibilities (rate limiting, etc.).

### Consequences

* Good, because clients see a single entry point, and cross-cutting concerns live in one place
* Good, because gateway patterns (routing, filters, token relay, possibly BFF) are learned in code, and it integrates with Spring Security and OAuth2 (ADR-0015)
* Bad, because there is one more Spring Boot application to build and run (seven deployables in total)
* Bad, because the gateway is a single choke point and must be kept thin

## Pros and Cons of the Options

### No gateway

* Good, because it is the simplest
* Bad, because clients must know every service, and cross-cutting concerns are duplicated

### Envoy / Traefik / Kong

* Good, because they are configured rather than coded, and production-grade
* Bad, because you learn infrastructure configuration rather than gateway code, and JWT validation needs extra parts in some of them

### Custom Go gateway

* Good, because of full control
* Bad, because it rebuilds solved problems
