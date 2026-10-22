---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Kafbat UI for browsing Kafka locally

## Context and Problem Statement

During development we need to browse topics (including DLT and redrive topics), messages, consumer groups and lag. Payloads are Protobuf and there's no schema registry, so decoding must work from local `.proto` files. Which Kafka UI do we use locally?

## Decision Drivers

* Protobuf decoding from local `.proto` files (no schema registry)
* Actively maintained and works with upstream Apache Kafka (ADR-0009)
* Shows consumer groups and lag

## Considered Options

* Kafbat UI
* Redpanda Console
* AKHQ
* No UI (CLI tools or kcat)

## Decision Outcome

Chosen option: "Kafbat UI", run as a container in the local Docker Compose stack, configured to decode payloads using the `.proto` files from `contracts/proto` (ADR-0041).

It's a development tool only; it isn't part of the AWS deployment, and replay goes through Operations (ADR-0056, ADR-0057), not the UI.

### Consequences

* Good, because events are readable in the UI without a schema registry.
* Good, because consumer groups, lag and DLTs are visible at a glance.
* Bad, because the topic-to-message-type mapping must be configured and kept in sync as topics are added.
* Neutral, because it's one more local container.

## Pros and Cons of the Options

### Kafbat UI

* Good, because it's the maintained fork of Provectus `kafka-ui` and decodes Protobuf from files.
* Bad, because the mapping of topics to message types is manual configuration.

### Redpanda Console

* Good, because it's polished and decodes Protobuf from files.
* Bad, because it's a vendor product with features that nudge towards Redpanda.

### AKHQ

* Good, because it's mature and feature-rich.
* Bad, because its Protobuf setup is more manual and the UI is less friendly.

### No UI

* Good, because there's nothing to run.
* Bad, because reading Protobuf payloads by hand is painful.
