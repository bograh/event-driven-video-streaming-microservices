---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Language per service, chosen by each language's strengths

## Context and Problem Statement

The stack includes both Spring Boot (Java) and Go. ADR-0013 defined six services. We need to decide which language each service uses.

## Decision Drivers

* Balanced learning across both languages
* Use each language where it is strongest

## Considered Options

* Split by strength (3 Spring Boot + 3 Go)
* Mostly Java (5 Spring Boot + 1 Go)
* Mostly Go (1 Spring Boot + 5 Go)

## Decision Outcome

Chosen option: "Split by strength".

| Service | Language | Rationale |
|---|---|---|
| Identity | Spring Boot | Spring Security ecosystem for authentication |
| Video | Spring Boot | Rich domain and status lifecycle, JPA, mature Kafka and transactional patterns |
| Engagement | Spring Boot | CRUD-heavy domain with relational data |
| Media Processing | Go | Managing FFmpeg processes, concurrency, small images |
| Notification | Go | Lightweight event consumer and dispatcher |
| Analytics | Go | High-throughput consumption and aggregation of view events |

Versions, build tools and libraries for each language are separate decisions.

### Consequences

* Good, because there is balanced, hands-on learning in both languages, and each is used where it fits best
* Good, because the Protobuf contracts (ADR-0010) are exercised from both sides
* Bad, because Kafka, Protobuf, S3, observability and config setup must exist in both languages
* Bad, because Go services must validate auth tokens issued by the Spring Boot Identity service. The auth mechanism is a separate decision.
