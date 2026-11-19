---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The gateway rate-limits view reports, likes and comments using Redis

## Context and Problem Statement

View reports are anonymous and client-triggered (ADR-0150), and likes and comments are writes. Should they be rate-limited? (Deferred to phase 4 by spec §13.2.)

## Considered Options

* Spring Cloud Gateway's `RequestRateLimiter` on the existing Redis
* No limits for now

## Decision Outcome

Chosen option: "The gateway's rate limiter on Redis". Bernard accepted the recommendation.

* The limiter applies to view reports, likes and comment writes. It is keyed by user ID, or by client IP for anonymous requests. Over the limit, the gateway answers 429.
* The limit values are set in the phase 4a plan.

### Consequences

* Good, because it reuses Redis (ADR-0020) and needs no service changes
* Bad, because clients behind one IP share an anonymous limit
