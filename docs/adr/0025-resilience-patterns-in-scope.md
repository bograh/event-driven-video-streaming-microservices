---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Circuit breakers and resilience patterns are in scope

## Context and Problem Statement

Services depend on each other and on infrastructure: Identity, PostgreSQL, Kafka, Redis and S3/SeaweedFS. Failures and slowness in a dependency should not cascade. Resilience is also a learning goal in its own right.

## Decision Outcome

Resilience is an explicit, first-class requirement. It covers at least:

* Circuit breakers on synchronous calls to other services and infrastructure
* Timeouts on every outbound call
* Retries with backoff (and jitter) for transient failures, only where the operation is safe to retry
* Bulkheads / concurrency limits where one dependency could exhaust shared resources (e.g. FFmpeg workers)
* Graceful degradation / fallbacks where they make sense for the business
* Resilient event consumption: retry, dead-letter handling and idempotent consumers

Libraries, exactly where each pattern applies, and the configuration values are separate decisions. They depend on the synchronous call graph and on the Kafka error-handling design.

### Consequences

* Good, because failure handling is designed in rather than bolted on
* Good, because it is hands-on learning with resilience patterns in both Java and Go
* Bad, because every service needs explicit failure-mode design and tests that inject faults
