---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
---

# Notification channels: email and Server-Sent Events

## Context and Problem Statement

Users should learn when their video has finished processing or has failed (ADR-0002, capability 7). We need to decide which channels the Notification service delivers through.

## Considered Options

* Email
* In-app notifications (stored and fetched via API)
* Real-time push to the browser (SSE or WebSockets)
* Webhooks

## Decision Outcome

Chosen options: "Email" and "Real-time push via Server-Sent Events (SSE)".

* Email is sent over SMTP, which keeps it portable. A local mail catcher and the production SMTP provider are separate decisions.
* SSE streams flow from Notification through the gateway to the browser. Only authenticated BFF sessions can open them.
* A future mobile client is expected. Mobile push (e.g. FCM/APNs) would be an added channel through a new ADR.

### Consequences

* Good, because email is a durable channel the user receives even when offline
* Good, because SSE is simpler than WebSockets (one-way, plain HTTP, browser auto-reconnect with `Last-Event-ID`) and fits server-to-client notifications
* Bad, because SSE is best-effort: a user who is not connected misses the push. Email, or a later in-app inbox, is the durable fallback. Whether events are replayed on reconnect is a separate decision.
* Bad, because long-lived SSE connections pass through Spring Cloud Gateway and the BFF session, so timeouts, buffering and session expiry must be handled
* Bad, because with more than one Notification instance, a user's SSE connection may be on a different instance from the one handling the event. Fan-out across instances is a separate decision.
* Neutral: Notification now also serves HTTP (the SSE endpoint) as well as consuming events

## Pros and Cons of the Options

### In-app notifications

* Good, because it gives a durable inbox for the SPA
* Bad, because it is more API surface. Not chosen now; it can be added later.

### WebSockets

* Good, because it is bidirectional
* Bad, because two-way traffic is not needed, and it is more complex through the gateway

### Webhooks

* Bad, because there is no use case in this project
