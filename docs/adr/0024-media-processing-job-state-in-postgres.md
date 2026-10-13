---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Media Processing keeps job state in its own PostgreSQL database

## Context and Problem Statement

Media Processing (Go) consumes `VideoUploaded`, runs FFmpeg, writes outputs to S3, and publishes a completed or failed event. It needs to track jobs, detect duplicate deliveries and record attempts and errors. The preference was Redis where it fits, and PostgreSQL otherwise.

## Decision Drivers

* Job records must be durable and inspectable after the fact (failed jobs, attempts, errors, output keys, rendition metadata)
* Duplicate-delivery detection must be as durable as the job record
* Kafka consumer groups already ensure one consumer per partition, which mostly removes the need for distributed locks
* Avoid mixing service data into the gateway's Redis session store (ADR-0020)

## Considered Options

* Stateless (no store)
* PostgreSQL only (`media` logical database)
* PostgreSQL for job records plus Redis for in-flight leases
* Redis only (with AOF and a separate logical DB/ACL user)
* Job state as S3 markers

## Decision Outcome

Chosen option: "PostgreSQL only", in a `media` logical database on the shared server (ADR-0022). It has a job table that includes duplicate detection (a unique constraint on the triggering video/event).

Redis was assessed and found not applicable. Its main advantage, leases and locks, is largely provided by Kafka partition assignment. Its weaknesses (durability under default persistence, querying) hit the core needs.

### Consequences

* Good, because job history is durable and queryable, and duplicate detection is transactional with job creation
* Good, because there is no new infrastructure and Redis stays dedicated to the gateway
* Bad, because there is more code than a stateless worker (job table, migrations, state transitions)
