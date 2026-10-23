---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Spring for Apache Kafka is the Kafka client for the Spring services

## Context and Problem Statement

ADR-0037 chose franz-go for the Go services. No decision covers the Spring services or the Java messaging library (ADR-0073). They need to publish from the outbox (ADR-0034), consume with classified retries, DLT and pause (ADR-0036, ADR-0055), support redrive topics (ADR-0056), and set the record headers (ADR-0076). Which Kafka client do the Spring services use?

## Decision Drivers

* Fits Spring Boot 4.1 idioms
* Proven handling of the subtle parts (commit timing, rebalances, retries)
* Maps onto the decided error-handling design
* The Java library should add the project's patterns, not reimplement a consumer framework

## Considered Options

* Spring for Apache Kafka
* Plain `kafka-clients`
* Spring Kafka for consuming, plain `KafkaProducer` for the outbox relay

## Decision Outcome

Chosen option: "Spring for Apache Kafka".

* Publishing uses `KafkaTemplate`. Consuming uses `@KafkaListener` containers.
* ADR-0036 maps onto `DefaultErrorHandler` (exponential backoff, non-retryable exceptions for permanent failures) with a `DeadLetterPublishingRecoverer` whose destination resolver produces `<topic>.<consumer-group>.dlt` (ADR-0055). Open circuit breakers pause and resume listener containers.
* The Java messaging library (ADR-0073) builds on it: outbox, classification rules, DLT naming, redrive subscription, record headers and tracing.
* The producer partitioner is Kafka's default murmur2 partitioner, matching the Go side (ADR-0033, tests/partitioning).

### Consequences

* Good, because the decided error-handling design is mostly configuration of proven components.
* Good, because comparing it with the low-level franz-go library shows how a framework and a bare client solve the same problems.
* Bad, because some mechanics are hidden behind framework abstractions, so the library must document what it relies on.
* Neutral, because the Java and Go libraries will differ in shape while implementing the same behaviour; cross-language tests keep them aligned.

## Pros and Cons of the Options

### Spring for Apache Kafka

* Good, because it's idiomatic, proven and maps directly onto ADR-0036.
* Bad, because the framework hides some mechanics.

### Plain `kafka-clients`

* Good, because every mechanism is visible and the Java and Go libraries look alike.
* Bad, because it means much more code and subtle bugs in areas Spring Kafka already handles.

### Mixed

* Good, because it gives full control over relay publishing.
* Bad, because there are two styles in one library for little gain.
