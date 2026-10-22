---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Testing: a pyramid with real infrastructure via Testcontainers, plus explicit failure-scenario tests

## Context and Problem Statement

Event-driven systems fail between services: duplicates, reordering, crashes mid-flow and broker outages. The architecture has explicit answers for these (ADR-0032 to ADR-0036, ADR-0043, ADR-0044), and they need to be proven. Mocks don't reproduce Kafka behaviour such as rebalances and redelivery. What is the testing strategy?

## Decision Drivers

* Prove the failure handling the architecture was designed around
* Test against real Kafka, Postgres and S3-compatible storage
* Fast, precise feedback for domain logic
* Same approach in Java and Go

## Considered Options

* Test pyramid with real infrastructure (Testcontainers) and failure-scenario tests
* Unit tests with mocks, plus end-to-end tests
* The pyramid plus consumer-driven contract tests (Pact)
* End-to-end tests only

## Decision Outcome

Chosen option: "Test pyramid with real infrastructure and failure-scenario tests".

* **Unit tests** for domain logic: state machines, version-guard decisions, precondition checks and error classification.
* **Integration tests per service with Testcontainers** (Java and Go) using real Kafka, Postgres and SeaweedFS: outbox publishing and sweeping, consumers, idempotency, DLT and redrive routing.
* **Failure-scenario tests**, at least:
  * duplicate delivery of each kind of event;
  * out-of-order events across topics (version guard);
  * a crash between the database commit and the publish (sweeper recovers);
  * a consumer killed or a partition revoked during a transcode;
  * a broker or dependency outage that opens a circuit breaker and pauses partitions;
  * a job that finishes after its video was deleted.
* **A small end-to-end suite** against the Docker Compose stack: upload → READY → notification; user deletion → full cascade.
* **Contracts:** `buf breaking` in CI, plus a test that the Java and Go producers pick the same partition for the same key (murmur2, ADR-0033).

Open: the CI setup that runs Testcontainers; test data and fixtures; whether end-to-end tests run on every push or nightly.

### Consequences

* Good, because the designed failure handling is proven, not assumed.
* Good, because real infrastructure catches behaviour mocks hide.
* Good, because unit tests stay fast for domain logic.
* Bad, because integration tests are slower and need Docker in CI.
* Bad, because failure-scenario tests need hooks to inject crashes at precise points (e.g. between commit and publish).

## Pros and Cons of the Options

### Pyramid with real infrastructure

* Good, because it proves failure handling against real behaviour.
* Bad, because it's slower and needs Docker in CI.

### Mocks plus end-to-end

* Good, because it's fast.
* Bad, because mocks don't behave like Kafka, so key behaviours go untested.

### Pyramid plus Pact

* Good, because it teaches Pact.
* Bad, because it overlaps heavily with Protobuf and `buf breaking`.

### End-to-end only

* Good, because there are few tests to write.
* Bad, because tests are slow and flaky, failures are hard to pinpoint, and precise failure injection isn't possible.
