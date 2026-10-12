---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Gateway sessions stored in Redis 8 via Spring Session

## Context and Problem Statement

The BFF pattern (ADR-0019) makes the gateway stateful: it holds each browser session's OAuth2 tokens. We need a session store that survives gateway restarts and supports more than one gateway instance.

## Considered Options

* Redis-protocol store via Spring Session (Valkey or Redis 8)
* Relational database via Spring Session JDBC
* In-memory (single instance)

## Decision Outcome

Chosen option: "Redis-protocol store via Spring Session", using **Redis 8**.

### Consequences

* Good, because it is fast, sessions expire through native TTLs, and gateway instances can scale horizontally
* Good, because it can be reused later for gateway concerns such as rate limiting, if chosen
* Bad, because it is one more container to run
* Neutral: Redis 8 is licensed AGPLv3 / source-available, which is fine for a personal project. Since the gateway uses only the Redis protocol through Spring Session, switching to Valkey (BSD) would be a configuration change.

## Pros and Cons of the Options

### Valkey

* Good, because it is BSD-licensed, run by the Linux Foundation, and supported by AWS ElastiCache
* Neutral: it is protocol-compatible, so it was rejected by preference rather than for a technical reason

### Spring Session JDBC

* Good, because it reuses a relational database
* Bad, because it is slower and needs expired-session cleanup

### In-memory

* Bad, because restarts log everyone out, and only a single gateway instance is possible
