---
status: accepted (DLT naming superseded by ADR-0055)
date: 2026-10-21
decision-makers: Bernard Ograh
---

# Consumers classify failures: permanent errors go to a dead-letter topic, transient errors get blocking retries, and downstream outages pause consumption

## Context and Problem Statement

Consumers will fail to process some events. The failures differ: transient errors (Postgres restarting, an SMTP timeout) succeed if retried after a short wait; permanent errors (bytes that won't deserialize, a bug triggered by one event) fail every time; and downstream outages (SMTP or S3 down for minutes) affect every event, not one. Resilience patterns, including circuit breakers and dead-lettering, are in scope (ADR-0025). We need a retry strategy that doesn't lose events, doesn't block a partition forever, and doesn't flood dead-letter topics during an outage.

## Decision Drivers

* No event is silently lost
* A single bad event must not block its partition indefinitely
* Don't send healthy events to a dead-letter topic just because a dependency is down
* Work the same way in Java (Spring Kafka) and Go
* Avoid multiplying topics (ADR-0031 already has one topic per event type)
* Connect to the circuit breakers already in scope (ADR-0025)

## Considered Options

* Blocking retries, then a dead-letter topic
* Non-blocking retry topics, then a dead-letter topic
* Classify, then handle

## Decision Outcome

Chosen option: "Classify, then handle". Each consumer classifies the failure and handles it as follows:

| Classification | Handling |
|---|---|
| **Permanent** (deserialization failure, validation or programming error that will repeat) | Sent straight to the dead-letter topic `<topic>.dlt`, with no retries |
| **Transient** (timeouts, connection resets, lock or serialization conflicts) | Short blocking retries with exponential backoff and jitter while the partition waits; after the maximum number of attempts, sent to `<topic>.dlt` |
| **Downstream outage** (the circuit breaker for a dependency is open) | The consumer pauses its assigned partitions and resumes them when the breaker allows calls again. Events are not dead-lettered |

* Precondition rejections (ADR-0032) are not failures: they are logged, counted and skipped.
* An error that hasn't been classified is treated as transient. If it keeps failing, it ends up in the dead-letter topic after the retries, so it is never lost.
* Each dead-lettered event keeps its original key and payload, and carries metadata for diagnosis (original topic, partition and offset, error class and message, attempt count, timestamp).
* Blocking retries and pauses must stay within the client's liveness limits (e.g. `max.poll.interval.ms`), so that a slow retry doesn't trigger a consumer-group rebalance. Paused consumers keep polling, which returns no records while paused but keeps them in the group.

The following are separate decisions: the retry counts and backoff values, the circuit-breaker library and thresholds, how dead-lettered events are inspected and replayed, and alerting on dead-letter topics and on long pauses.

### Consequences

* Good, because poison messages never waste retries or block a partition for long
* Good, because transient errors usually recover with no visible effect and in the original order
* Good, because outages don't flood dead-letter topics: consumption stops, then resumes where it left off
* Good, because it needs only one extra topic per event type (`.dlt`), and it can be built the same way in Java and Go
* Good, because it connects retries to circuit breakers, which teaches how resilience patterns work together
* Bad, because every consumer must classify its errors correctly. A misclassified error either wastes retries or is dead-lettered too early
* Bad, because a transient failure still delays the rest of its partition during the blocking retries
* Bad, because pausing on an open breaker builds up consumer lag that must be watched
* Neutral, because dead-lettered events need tooling or a procedure to replay them

## Pros and Cons of the Options

### Blocking retries, then a dead-letter topic

* Good, because it is simple and keeps order
* Bad, because poison messages waste retries, and outages send every event to the dead-letter topic

### Non-blocking retry topics

* Good, because the main partition keeps flowing during retries
* Bad, because with one topic per event type, the number of topics multiplies; Go has no built-in support; and order is broken (tolerated by the version guard, but the guard fires more often)
