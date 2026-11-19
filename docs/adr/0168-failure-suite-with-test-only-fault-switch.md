---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The failure suite runs compose scenarios, using a test-only fault switch for dead-letter and replay tests

## Context and Problem Statement

Phase 5 completes the cross-service failure suite (ADR-0072). Testing dead-letter, fix and replay end to end needs a record that fails and later succeeds, which a malformed record can't do. How are faults injected?

## Considered Options

* Compose scenarios plus a test-only fault switch
* Compose scenarios with no fault switch
* Also Toxiproxy
* Testcontainers only

## Decision Outcome

Chosen option: "Compose scenarios plus a test-only fault switch". Bernard accepted the recommendation.

* Each service keeps its Testcontainers failure tests (ADR-0070).
* Compose scenarios add: the user-deletion cascade; a poison record ending up in the DLT; and pausing SeaweedFS (`docker pause`), which pauses partitions until it comes back.
* A fault switch, available only in a dev profile and guarded by a build-time test like the old stub identity (ADR-0072), makes a consumer fail chosen keys. Turning it off and replaying proves DLT, fix and replay end to end.

### Consequences

* Good, because the whole dead-letter lifecycle is tested across real services
* Bad, because test-only code ships in each service, so the guard test is essential
