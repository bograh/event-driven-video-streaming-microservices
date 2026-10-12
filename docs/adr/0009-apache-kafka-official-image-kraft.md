---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Run upstream Apache Kafka (official image, KRaft mode) locally

## Context and Problem Statement

ADR-0005 chose Kafka as the event backbone. We need to choose which Kafka distribution runs in local Docker Compose development.

## Decision Drivers

* Learning upstream Kafka, so the knowledge transfers to any provider (self-hosted, MSK, Confluent Cloud)
* Portability and permissive licensing
* Lightweight enough for a laptop

## Considered Options

* Apache Kafka official image (`apache/kafka`, KRaft)
* Confluent Platform images (`confluentinc/cp-kafka`)
* Redpanda
* Other

## Decision Outcome

Chosen option: "Apache Kafka official image (`apache/kafka`) in KRaft mode", with no ZooKeeper.

### Consequences

* Good, because it is pure upstream Kafka under Apache 2.0, and configs and operations transfer to any Kafka deployment
* Good, because a single-broker KRaft container is simple to run
* Bad, because no schema registry or UI is bundled. Those are separate decisions if needed.
* Neutral: a single broker means replication factor 1 locally, so replication and failover behaviour cannot be exercised unless we add brokers later

## Pros and Cons of the Options

### Confluent Platform

* Good, because it is common in tutorials and Schema Registry integrates neatly
* Bad, because the images are heavier, and some components use the Confluent Community License

### Redpanda

* Good, because it is lightweight and fast, with a built-in registry and console
* Bad, because it is not Kafka internally, so operational learning does not fully transfer, and it uses the BSL license
