---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Identity is served under `/auth` on the gateway origin, and the issuer includes the prefix

## Context and Problem Statement

ADR-0021 routes Identity's endpoints through the gateway on one origin, and left open whether a path prefix is used. The prefix also sets the token issuer.

## Considered Options

* An `/auth` prefix
* Root paths (`/login`, `/oauth2/**`, `/.well-known/**`)

## Decision Outcome

Chosen option: "An `/auth` prefix". Bernard accepted the recommendation.

* Identity runs with `server.servlet.context-path=/auth`. The gateway has one route, `/auth/**`, to Identity, and doesn't strip the prefix.
* The issuer is the public gateway URL plus `/auth`, for example `http://localhost:8081/auth`. Discovery is at `/auth/.well-known/openid-configuration`.
* The gateway forwards `X-Forwarded-*` headers, and Identity trusts them, so that redirects use the public origin (ADR-0021).
* The gateway uses Identity's internal address for back-channel calls (token endpoint, JWKS). It doesn't use discovery: the issuer is configured, and each endpoint is set explicitly.
* Identity's login cookie is `IDENTITY_SESSION` with path `/auth`. The gateway's cookie is `SESSION` with path `/`. They can't overwrite each other.

### Consequences

* Good, because one route covers Identity, and no Identity path can clash with an API path
* Bad, because the issuer has a path, so every client must be configured with it exactly
