---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
supersedes: ADR-0004
---

# S3-API object storage: SeaweedFS first, AWS S3 later; drop LocalStack

## Context and Problem Statement

Once Lambda was dropped (ADR-0006), S3 became the only AWS service in the stack. LocalStack's main reason for being in ADR-0004 was emulating S3 and Lambda, and since March 2026 it needs an account and auth token. We need to decide what provides object storage during development and later.

The services still run locally under Docker Compose. ADR-0004's local-first approach stays; only the LocalStack part changes. No AWS account exists yet.

## Decision Drivers

* Pre-signed PUT/GET URLs and multipart uploads must work, because the upload and playback flows depend on them
* Portability: code uses only the S3 API through the AWS SDKs (ADR-0005, ADR-0006)
* No AWS account yet, so we need a self-hosted store that runs in Docker Compose
* Avoid unmaintained software. MinIO's community edition is archived and no longer publishes images.

## Considered Options

* LocalStack (Hobby plan)
* Real AWS S3, with a self-hosted fallback: MinIO (last image or built from source), SeaweedFS, Garage or RustFS

## Decision Outcome

Chosen option: "Real AWS S3, with SeaweedFS as the self-hosted store". SeaweedFS (with its S3 gateway) is the object store used during development until the AWS account is set up. After that, AWS S3 is the target. LocalStack is dropped.

Services access storage only through the S3 API via the AWS SDKs (Java for Spring Boot, Go for Go services). The endpoint, region, credentials and addressing style are configuration, so moving from SeaweedFS to AWS S3 needs no code changes.

### Consequences

* Good, because SeaweedFS is Apache 2.0, actively maintained, written in Go, and runs as a single container for local use
* Good, because there is no LocalStack account or token dependency
* Good, because the same code runs against SeaweedFS and AWS S3
* Bad, because SeaweedFS's S3 compatibility is broad but not complete. A compatibility spike will be done before building on it: pre-signed PUT from the Java and Go SDKs, multipart upload, and pre-signed GET.
* Bad, because behaviour may differ subtly once we switch to AWS S3 (error codes, consistency, URL style), so we will re-verify then
* Neutral: AWS IAM, credentials and bucket setup are deferred until the AWS account exists

## Pros and Cons of the Options

### LocalStack (Hobby)

* Good, because it emulates AWS behaviour closely
* Bad, because it needs an account and auth token, and the vendor's licensing has already changed once

### MinIO (last published image or built from source)

* Good, because it is familiar and well documented
* Bad, because it is archived with no security fixes, and building from source adds maintenance

### Garage

* Good, because it is small and simple
* Bad, because it is AGPL, its S3 feature set is deliberately narrower, and it needs a one-time layout/key setup step

### RustFS

* Good, because it is MinIO-like and Apache 2.0
* Bad, because it is newer and less battle-tested
