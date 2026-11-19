---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# A deleted user's personal data is gone from Kafka within 30 days

## Context and Problem Statement

After the cascade, a deleted user's personal data can still be in event topics (7 days) and dead-letter topics (30 days) (ADR-0078). ADR-0066 already accepts the event-topic part. Is the dead-letter part acceptable?

## Considered Options

* Accept it; erasure completes within 30 days
* Shorten dead-letter retention

## Decision Outcome

Chosen option: "Accept it". Bernard accepted the recommendation.

Service databases are erased by the cascade. Kafka is erased by retention, so a user's data is fully gone within 30 days of deletion. This bound is documented with the cascade.

### Consequences

* Good, because dead letters keep their full 30 days for fixing and replaying
* Bad, because erasure isn't immediate everywhere
