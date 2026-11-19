---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Notification is one Go deployable; the gateway routes `/notifications/**` and a stream route with no timeout

## Context and Problem Statement

How is Notification deployed, and how does the gateway route to it, given that the 10-second route timeout (ADR-0110) would cut every live-push stream?

## Decision Outcome

Bernard accepted the proposed defaults.

* One Go module and one deployable, running the HTTP API and every consumer in one process. Compose runs 2 replicas. Fan-out across instances is proven by an integration test that runs two instances.
* The gateway routes `/notifications/**` to Notification with the usual breaker, 10-second timeout and 503 fallback (ADR-0110).
* A separate route for `GET /notifications/stream` has no response timeout, and its breaker counts only failures to connect. Streams are BFF-session only (ADR-0063).
* The API: `GET /notifications` (cursor-paged), `GET /notifications/unread-count`, `POST /notifications/{id}/read` and `POST /notifications/read-all`.

### Consequences

* Good, because there is one thing to build and deploy, and streams work through the gateway
* Bad, because the stream route is the one route that can hold a connection open indefinitely, apart from the 15-minute server cap (ADR-0141)
