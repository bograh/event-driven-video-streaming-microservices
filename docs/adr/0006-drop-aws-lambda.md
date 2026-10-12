---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Drop AWS Lambda; use containerised services for all compute

## Context and Problem Statement

The original stack included AWS Lambda. Since then we chose Kafka specifically to avoid vendor lock-in (ADR-0005), and local-first development (ADR-0004). Does Lambda still fit?

## Decision Drivers

* Consistency with the reason for choosing Kafka: avoiding vendor lock-in
* Lambda's native triggers are S3, SQS, SNS and EventBridge, not Kafka. Kafka-triggered Lambdas need an MSK or self-managed Kafka event source mapping, which LocalStack emulates only in paid tiers.
* Lambda limits (15 min, 10 GB memory and `/tmp`) make FFmpeg transcoding of longer videos awkward
* Since March 2026, running LocalStack locally needs an account and auth token. The free Hobby plan covers this personal, non-commercial project, but it is an extra dependency.

## Considered Options

* Drop Lambda entirely
* Keep Lambda as a narrow S3 → Kafka bridge
* Keep Lambda for real work (thumbnails, notifications, transcoding) and narrow ADR-0005's lock-in goal to messaging only
* Replace Lambda with a portable FaaS (Knative or OpenFaaS)

## Decision Outcome

Chosen option: "Drop Lambda entirely". All compute runs as Spring Boot and Go services in containers. Object storage is accessed through the S3 API via the AWS SDKs: real S3 in AWS, an S3-compatible store locally. The local store is a separate decision.

The pattern for detecting a finished upload changes because there is no storage-event trigger. The client uploads directly to object storage using a pre-signed URL, then calls a "complete upload" endpoint. The owning service checks that the object exists and publishes `VideoUploaded` to Kafka. A lifecycle rule cleans up orphaned uploads where "complete" is never called.

### Consequences

* Good, because it is consistent with ADR-0005: compute and messaging are portable, and only the S3 API (a de facto standard) is shared with AWS
* Good, because local development no longer needs Lambda emulation
* Good, because transcoding has no execution-time limits
* Bad, because there is no hands-on serverless experience in this project
* Bad, because upload completion depends on the client calling the "complete" endpoint, so orphan cleanup is needed
* Neutral: the stack is now Spring Boot, Go, Kafka and S3-compatible storage. ADR-0004 (LocalStack) should be revisited, since its main reason was emulating S3 and Lambda.

## Pros and Cons of the Options

### Keep Lambda as S3 → Kafka bridge

* Good, because it gives light serverless exposure and relies on native S3 events
* Bad, because AWS coupling remains at the storage edge, and LocalStack is still required

### Keep Lambda for real work

* Good, because it means more serverless learning
* Bad, because it contradicts ADR-0005's reason, and transcoding hits Lambda's limits

### Portable FaaS (Knative / OpenFaaS)

* Good, because it is portable serverless
* Bad, because it requires Kubernetes, which was rejected in ADR-0004
