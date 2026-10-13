---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Notification keeps its state in its own PostgreSQL database

## Context and Problem Statement

Notification sends email and Server-Sent Events (ADR-0027). It needs its own data: at minimum, a local read model of user contact details (such as email addresses) built from Identity's events, because other services' events will not carry them (ADR-0026). Later it may also need notification history, for SSE replay or an inbox. Where should this state live?

## Decision Drivers

* Data ownership per service (ADR-0022)
* Durability of the user read model
* Keep personal data off Kafka topics where possible
* Avoid new infrastructure

## Considered Options

* Its own logical database on the shared PostgreSQL server
* Redis 8 (already running for gateway sessions)
* No store of its own (events carry everything Notification needs)

## Decision Outcome

Chosen option: "Its own logical database on the shared PostgreSQL server", following ADR-0022: a dedicated database and database user for Notification on the shared server.

The following are separate decisions: the exact schema, whether notification history is stored, SSE replay on reconnect, and SSE fan-out across instances.

### Consequences

* Good, because it is consistent with the other services, with no new infrastructure or pattern
* Good, because the user read model is durable and can be rebuilt from Identity's events if needed
* Good, because email addresses only need to travel on Identity's events, not on every other service's events
* Bad, because Notification's copy of user data is eventually consistent with Identity (for example, an email change takes effect after the event is consumed)
* Neutral, because if SSE fan-out across instances later needs a pub/sub mechanism, that is a separate decision

## Pros and Cons of the Options

### Redis 8

* Good, because it is already running and could help with SSE fan-out later
* Bad, because it is a weaker fit for a durable read model, and it mixes service data into the gateway's infrastructure

### No store of its own

* Good, because the service is stateless
* Bad, because personal data spreads across many events and topics, and producers must know what Notification needs
