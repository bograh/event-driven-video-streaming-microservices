---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Application-level sweeper for orphaned uploads

## Context and Problem Statement

Under ADR-0006 the client uploads directly to object storage using a pre-signed URL, then calls a "complete upload" endpoint. If the client never calls "complete", an orphaned object (or incomplete multipart upload) is left behind. Something must clean these up.

## Decision Drivers

* Portability across S3-compatible stores (ADR-0005 / ADR-0006)
* Local S3-compatible stores and emulators may not enforce lifecycle rules
* Cleanup should be visible in, and testable through, our own code

## Considered Options

* Object-store lifecycle rules (expiration and abort-incomplete-multipart-upload)
* Application-level sweeper

## Decision Outcome

Chosen option: "Application-level sweeper". A scheduled job in the service that owns uploads finds uploads still marked pending after a configured threshold. It aborts their multipart uploads, deletes their objects, and marks them expired or failed.

### Consequences

* Good, because it works the same on any S3-compatible store
* Good, because it can be tested and observed like the rest of our code, and the metadata state stays consistent with storage
* Bad, because we write and run code that lifecycle rules would give us for free
* Neutral: S3 lifecycle rules can still be added in AWS as defence in depth. That is a later, optional decision.
