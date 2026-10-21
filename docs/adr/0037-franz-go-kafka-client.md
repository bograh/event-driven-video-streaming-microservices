---
status: accepted
date: 2026-10-21
decision-makers: Bernard Ograh
---

# franz-go as the Go Kafka client

## Context and Problem Statement

The Go services (Media Processing, Notification, Analytics; ADR-0014) need a Kafka client. The Apache Kafka project only maintains the Java client, so every Go client is maintained by someone else. Earlier decisions set three requirements:

1. Partition keys must hash with murmur2, to match the Java producers (ADR-0033)
2. Seeking to offsets stored in Postgres on partition assignment, for Analytics (ADR-0035)
3. Pausing and resuming partitions while a circuit breaker is open (ADR-0036)

## Decision Drivers

* Meets the three requirements above
* Pure Go, with no cgo, for simple builds and container images
* Actively maintained
* Kafka protocol coverage (idempotent producer, consumer groups)

## Considered Options

* franz-go (`github.com/twmb/franz-go`)
* confluent-kafka-go (wraps librdkafka)
* Sarama (`github.com/IBM/sarama`)

## Decision Outcome

Chosen option: "franz-go". It is pure Go. Its default partitioner hashes keys with murmur2, the same as Java. It provides partition-assignment and revocation callbacks for seeking to stored offsets, and it supports pausing and resuming partitions. It is actively maintained and covers the Kafka protocol widely.

Protobuf serialization is done by the application (ADR-0010), not by the client.

### Consequences

* Good, because builds and images need no C toolchain
* Good, because keys map to the same partitions as Java producers with no extra configuration
* Good, because the offset-seek and pause/resume requirements are met directly
* Bad, because it is mostly maintained by one person, rather than by a company or the Apache project
* Bad, because the Java and Go services use different client libraries, so client behaviour and configuration names differ between languages
* Neutral, because the murmur2 default should still be checked in a test that a Java and a Go producer send the same key to the same partition

## Pros and Cons of the Options

### confluent-kafka-go

* Good, because it is very mature and backed by Confluent
* Bad, because it needs cgo, and its default partitioner is not murmur2 (you must set `partitioner=murmur2_random`)

### Sarama

* Good, because it is pure Go and long-established
* Bad, because its default hash is FNV-1a, so murmur2 needs a custom hasher, and its consumer-group API is generally considered clunkier
