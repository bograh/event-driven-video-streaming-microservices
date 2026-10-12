---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Validate tokens at the gateway only; services trust gateway-supplied identity

## Context and Problem Statement

The Identity service issues JWTs (ADR-0015), and Spring Cloud Gateway is the single entry point (ADR-0016). We need to decide where JWTs are validated.

## Considered Options

* Gateway only; services trust identity headers from the gateway
* Gateway and every service (defence in depth / zero trust)
* Services only; the gateway just routes

## Decision Outcome

Chosen option: "Gateway only". The gateway validates the JWT and forwards the caller's identity (at least the user ID and roles) to downstream services in request headers. Services use those headers without verifying them.

This choice is only safe if these hold:

* The gateway strips any client-supplied identity headers before adding its own, so clients cannot spoof them
* Downstream services are not reachable except through the gateway. In Docker Compose this means only the gateway (and possibly Identity's public OAuth2/OIDC endpoints) is exposed to the host. Services share an internal network. Whether Identity's endpoints are reached through the gateway or exposed directly is a separate decision.

Header names and the exact claims forwarded will be fixed in the API design.

### Consequences

* Good, because services have no JWT/JWKS code, which keeps the Go services especially simple
* Good, because token validation logic lives in one place
* Bad, because there is no defence in depth: anything that reaches a service directly, or a compromised gateway, can forge identity
* Bad, because network isolation becomes a hard security requirement for every environment, including a future AWS deployment
* Neutral: Kafka consumers act on events, not user requests, so this decision does not affect them

## Pros and Cons of the Options

### Gateway and every service

* Good, because forged identity is impossible even if the gateway is bypassed
* Bad, because JWT validation is needed in every service, in both languages

### Services only

* Good, because the gateway stays a simple router
* Bad, because invalid requests reach the services, and validation is duplicated
