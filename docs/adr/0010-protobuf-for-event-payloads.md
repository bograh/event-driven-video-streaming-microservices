---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Protocol Buffers for event payloads

## Context and Problem Statement

Events are produced and consumed by both Spring Boot (Java) and Go services. We need a serialisation format, and a way for both languages to agree on event shapes and evolve them safely.

## Decision Drivers

* First-class support in both Java and Go
* Safe schema evolution
* A single source of truth for event contracts
* Learning value

## Considered Options

* JSON with informal schemas
* JSON Schema with a schema registry
* Apache Avro with a schema registry
* Protocol Buffers
* CloudEvents envelope (orthogonal to the options above)

## Decision Outcome

Chosen option: "Protocol Buffers". Event contracts are defined in `.proto` files, and Java and Go types are generated from them.

How contracts are enforced (schema registry or not), and whether a CloudEvents envelope is used, are separate decisions.

### Consequences

* Good, because codegen is first-class for both Java and Go, so there are no hand-written, drifting types
* Good, because it is compact and has well-defined evolution rules (field numbers, reserved fields)
* Good, because the same definitions can be reused for gRPC if synchronous inter-service calls are ever chosen
* Bad, because messages are binary, so inspecting them in Kafka needs protobuf-aware tooling or descriptors
* Bad, because it adds a codegen step to both the Java and Go builds

## Pros and Cons of the Options

### JSON (informal)

* Good, because it is human-readable and trivial to start with
* Bad, because there is no enforcement and types are duplicated by hand across languages

### JSON Schema + registry

* Good, because it is readable and the registry enforces compatibility
* Bad, because codegen quality varies in Java and Go

### Avro + registry

* Good, because it is the most mature Kafka tooling, with strong evolution checks
* Bad, because Go library support is less polished, and a registry is mandatory
