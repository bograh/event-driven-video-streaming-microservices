---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Enforce Protobuf contracts in CI with Buf; no runtime schema registry

## Context and Problem Statement

ADR-0010 chose Protocol Buffers for event payloads. We need a way to keep producers and consumers compatible as contracts evolve. Protobuf is a supporting technology here, not a learning focus.

## Decision Drivers

* Keep it simple: Protobuf is not a deep-dive topic for this project
* Fewer containers to run locally
* Catch breaking changes before they merge
* Keep the choice of Go Kafka client open (registry serializers are most mature in the cgo-based `confluent-kafka-go`)

## Considered Options

* No runtime registry: `.proto` files in source control, checked in CI with `buf lint` and `buf breaking`
* Confluent Schema Registry
* Apicurio Registry
* Karapace
* CI checks plus a runtime registry

## Decision Outcome

Chosen option: "No runtime registry; contracts checked in CI". `.proto` files are the single source of truth. `buf lint` and `buf breaking` run in CI. Java and Go code is generated from them at build time. Each message type is identified by its Kafka topic and/or a message header; the exact convention will be decided with the topic design.

Where the `.proto` files live, and how services consume them, depends on the repository layout, which is a separate decision.

### Consequences

* Good, because there is no extra infrastructure to run
* Good, because breaking changes are blocked at review and CI time
* Good, because any Go Kafka client works, since there is no dependency on registry serializers
* Bad, because there is no runtime check: a stale deployed consumer can receive a newer message. Protobuf evolution rules (additive fields, `reserved`) reduce the risk.
* Bad, because generic tools cannot decode messages without the `.proto` descriptors
