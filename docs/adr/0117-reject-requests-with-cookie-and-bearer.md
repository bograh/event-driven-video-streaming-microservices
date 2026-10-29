---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# The gateway rejects requests that carry both a session cookie and a bearer token

## Context and Problem Statement

ADR-0028 left open what the gateway does with a request that carries both the BFF session cookie and an `Authorization: Bearer` header.

## Considered Options

* Reject with 400
* The bearer token wins and the cookie is ignored
* The cookie wins and the bearer token is ignored

## Decision Outcome

Chosen option: "Reject with 400". Bernard accepted the recommendation.

* A request with both the gateway's `SESSION` cookie and an `Authorization: Bearer` header gets `400` `application/problem+json`, before any authentication.
* This applies to every path, public or protected, including `/auth/**`. Identity's own login cookie (`IDENTITY_SESSION`, ADR-0119) doesn't count.

### Consequences

* Good, because each request has exactly one authentication mechanism, which is easy to reason about and test
* Good, because a cookie can't silently skip CSRF by riding along with a bearer token
* Bad, because a client that sends both by mistake gets an error rather than a working request
