---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Apache Kafka as the event backbone

## Context and Problem Statement

Services communicate asynchronously through events such as `VideoUploaded`, `TranscodingCompleted` and `VideoViewed`. We need one messaging backbone for publishing and consuming them.

## Decision Drivers

* Avoid vendor lock-in to AWS-proprietary messaging services
* Learning value
* Fit for both workflow events and high-volume streams (views, analytics)
* Works locally (ADR-0004)

## Considered Options

* SNS + SQS fan-out
* EventBridge + SQS
* Apache Kafka
* Hybrid (SNS/SQS or EventBridge for workflows, Kafka or Kinesis for streams)
* RabbitMQ / Amazon MQ

## Decision Outcome

Chosen option: "Apache Kafka", because it is portable across clouds and on-prem, avoiding lock-in to AWS messaging services. It also gives a durable, replayable log that suits both workflow and analytics events.

### Consequences

* Good, because the backbone is portable: self-hosted, Amazon MSK, Confluent Cloud, Redpanda, etc.
* Good, because events can be replayed, consumer groups scale out, and ordering is kept per partition
* Good, because it supports stream processing for view counts and analytics
* Bad, because it is heavier to run locally than SNS/SQS, and MSK is relatively expensive if we deploy to AWS later
* Bad, because AWS-native sources do not publish to Kafka directly. S3 event notifications only target SNS, SQS, Lambda or EventBridge, so a bridge is needed to get S3 events into Kafka. The design of that bridge is a separate decision.
* Bad, because triggering Lambda from Kafka needs an MSK or self-managed Kafka event source mapping. LocalStack's MSK support is paid tier only, so the Lambda–Kafka integration is a separate decision.
* Neutral: S3 and Lambda remain AWS-specific. Lock-in avoidance applies to the messaging layer only, unless decided otherwise.

## Pros and Cons of the Options

### SNS + SQS

* Good, because it is simple, AWS-native and fully supported by the LocalStack free tier
* Bad, because it locks us into AWS, and events cannot be replayed

### EventBridge + SQS

* Good, because it offers content-based routing and archive/replay
* Bad, because it locks us into AWS, and LocalStack support is incomplete

### Hybrid

* Good, because each job gets the right tool
* Bad, because there are two systems to learn and operate

### RabbitMQ

* Good, because it is portable with flexible routing
* Bad, because it is a weaker fit for replayable streams and analytics
