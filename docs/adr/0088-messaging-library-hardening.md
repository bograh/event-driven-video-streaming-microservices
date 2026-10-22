---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Messaging library hardening: bounded producer blocking, Boot producer settings, migration order, purge start

## Context and Problem Statement

The whole-branch review of the Java messaging library (plan 0b) found behaviours that the earlier ADRs didn't specify:

* With Kafka unreachable, a send can block for `max.block.ms` (Kafka default 60 s) per row while the relay holds a database transaction, row locks and a pooled connection (ADR-0081, ADR-0082).
* The library's producer used only `bootstrap-servers`, ignoring Spring Boot's Kafka security and client settings.
* The library's own Flyway run (ADR-0087) was not ordered against the service's Flyway; running first on an empty database would make the service's Flyway see a non-empty schema without history.
* Purge tasks first ran one full interval after startup, so frequently restarted services might never purge (ADR-0084, ADR-0085).

How should the library behave in these cases?

## Decision Outcome

Chosen behaviour (the reviewer's recommendations, applied under the decision-maker's standing instruction to proceed with recommendations unless genuinely unsure):

* **Bounded blocking:** the library producer sets `max.block.ms` to **5 s** (below `request.timeout.ms` 10 s and `delivery.timeout.ms` 30 s, ADR-0083/0086). Within a batch, the publisher stops sending further rows after the first send or acknowledgement failure; the remaining rows stay unsent for a later sweep. One warning is logged per failed batch, not per row.
* **Boot producer settings:** the producer starts from Spring Boot's `spring.kafka` producer properties (security, SSL, client id, extra properties) and then applies the ADR-0083 settings, which always win.
* **Migration order:** when the service uses Spring Boot's Flyway, the library's migration runs **after** the service's migration (the library migrator depends on Boot's `flywayInitializer`). The library's own history table stays separate (ADR-0087).
* **Purge start:** purge tasks first run **1 minute** after startup, then at their configured interval. The sweeper keeps its interval as the initial delay.

### Consequences

* Good, because a Kafka outage costs at most a few seconds per batch of locks and connections, and a backlog drains once Kafka returns.
* Good, because secured clusters work with the same configuration as Boot's own clients.
* Good, because services using Flyway start cleanly on an empty database.
* Good, because purges run even in services that restart often.
* Bad, because during an outage most rows of a batch are skipped until the next sweep (by design; at-least-once is unchanged).
