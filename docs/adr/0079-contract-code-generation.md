---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Contract code generation: committed Go code via `buf generate`; Java generated at build time

## Context and Problem Statement

ADR-0041 builds the contracts as a Maven jar and a Go module, and left open the code-generation tooling, how contract packages are versioned, and the Go module path.

## Decision Drivers

* Go modules are normally consumed with generated code committed
* Java builds conventionally generate code at build time
* Reproducible, pinned generator versions

## Considered Options

* Go: `buf generate` with a pinned local `protoc-gen-go`, committed code; Java: `protobuf-maven-plugin` generating at build time
* Generate both at build time
* Commit generated code for both

## Decision Outcome

Chosen option: the first option, the decision-maker's request to proceed with the recommendation.

* **Go:** `contracts/proto/buf.gen.yaml` runs a pinned local `protoc-gen-go` into `contracts/go/`. The generated code is committed; CI regenerates it and fails on a diff. Module path: `github.com/bograh/event-driven-video-streaming-microservices/contracts/go`.
* **Java:** `contracts/java/pom.xml` uses `io.github.ascopes:protobuf-maven-plugin` with a pinned `protoc` to generate from `../proto` at build time, producing `com.bograh.streaming:contracts` (version `0.1.0-SNAPSHOT`, installed to the local Maven repository).
* **Versioning:** a single version for now, consumed locally (`replace` in Go, `mvn install` in Java). Publishing versioned packages is decided if the repo is split.
* **Proto packages:** `streaming.<area>.v1` (e.g. `streaming.video.v1`), with `java_package` `com.bograh.streaming.contracts.<area>.v1` and `go_package` under the module path.

### Consequences

* Good, because Go services consume normal Go code, and Java follows Maven conventions.
* Good, because generator versions are pinned.
* Bad, because the committed Go code must be regenerated with every proto change (enforced in CI).

## Pros and Cons of the Options

### Committed Go, build-time Java

* Good, because each language follows its own convention.
* Bad, because two generation mechanisms exist.

### Both at build time

* Good, because no generated code is committed.
* Bad, because Go modules with uncommitted generated code are awkward to consume.

### Both committed

* Good, because there's one approach.
* Bad, because committing generated Java is unusual and noisy.
