---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Identity service is an OAuth2/OIDC provider built with Spring Authorization Server

## Context and Problem Statement

Users must authenticate. Videos, comments and likes are owned by users. Both Spring Boot and Go services must verify who is calling (ADR-0014). We need to decide how authentication and token issuing work.

## Decision Drivers

* Standards-based tokens that both Java and Go can validate
* Learning value
* Avoid vendor lock-in (consistent with ADR-0005 and ADR-0006)

## Considered Options

* Identity as a full OAuth2/OIDC provider (Spring Authorization Server)
* Identity as a custom JWT-issuing auth service
* Off-the-shelf open-source IdP (Keycloak)
* Managed IdP (Cognito, Auth0)

## Decision Outcome

Chosen option: "Identity as a full OAuth2/OIDC provider". The Identity service uses Spring Authorization Server to issue signed JWT access tokens and publish OIDC discovery and JWKS endpoints. Spring Boot services validate tokens as OAuth2 resource servers. Go services validate JWTs using the JWKS.

The following are separate decisions: which grant types and clients are supported, token lifetimes and refresh, whether validation happens at a gateway or in each service, and how user data is stored.

### Consequences

* Good, because tokens are standards-based (OIDC) and can be validated the same way in Java and Go via JWKS
* Good, because it teaches OAuth2/OIDC flows properly
* Good, because there is no vendor lock-in and we could swap to another OIDC provider later without changing resource servers
* Bad, because there is significant configuration and conceptual surface area (clients, grants, consent, key rotation)
* Bad, because we own a security-critical component, including key management and password storage

## Pros and Cons of the Options

### Custom JWT auth service

* Good, because it is simpler and fully controlled
* Bad, because it is non-standard, and security-sensitive details are hand-rolled

### Keycloak

* Good, because it is production-grade with the least auth code
* Bad, because it means learning to configure Keycloak rather than build auth, it is a heavy container, and it reshapes ADR-0013

### Managed IdP

* Good, because it is the least effort
* Bad, because of vendor lock-in, which contradicts ADR-0005 and ADR-0006
