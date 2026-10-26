---
status: accepted
date: 2026-10-26
decision-makers: Bernard Ograh
---

# Gateway routes: a breaker per route, a 10 s response timeout, no retries, and a 503 fallback

## Context and Problem Statement

The gateway has a breaker per route through Spring Cloud CircuitBreaker with Resilience4j (ADR-0038, spec 2026-10-23 §6.1). ADR-0086 set the breaker defaults but left per-dependency timeouts, retries and failure rules to each service. What do the gateway's proxied routes do when a downstream service fails?

## Considered Options

* Breaker with 5xx counted, 10 s timeout, no retries, 503 fallback
* The same, plus a GET-only retry
* A breaker that counts only connection errors and timeouts

## Decision Outcome

Chosen option: "Breaker with 5xx counted, 10 s timeout, no retries, 503 fallback". Bernard accepted the recommendation.

* Each proxied route (in phase 1, the Video route) has its own Resilience4j breaker with the ADR-0086 defaults: it opens at ≥ 50 % failures over the last 20 calls (minimum 10), or slow calls over 5 s, and stays open for 30 s, then allows 3 trial calls.
* The time limiter allows 10 s per request. Connection errors, timeouts and 5xx responses count as failures. 4xx responses do not.
* There are no retries: `POST /videos` and `complete-upload` are not idempotent, and a GET-only retry isn't needed at this scale.
* When the breaker is open or a call fails, the client gets `503` `application/problem+json` with `Retry-After: 30`.
* The `/media` route's storage client follows the same rule: the AWS SDK's default retries are turned off, so the `media` breaker sees each failure and an outage fails fast. Bernard chose this on 2026-10-26, although GETs are safe to retry.

### Consequences

* Good, because a failing service is shed quickly and clients get a clear, retryable answer
* Good, because there's no risk of a duplicate upload from a gateway retry
* Bad, because a single transient failure reaches the client, which must retry

## Other options

* **GET-only retry:** hides some blips, but adds config and test surface for little gain now.
* **Connection errors and timeouts only:** a service that answers 500s quickly would never trip the breaker.
