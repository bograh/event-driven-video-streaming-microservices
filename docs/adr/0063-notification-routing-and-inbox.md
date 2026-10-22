---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Notification routing per event, with a stored in-app inbox

## Context and Problem Statement

Notification has two channels: email (durable) and SSE (best-effort; users who aren't connected miss it) (ADR-0027). It consumes Video's lifecycle events (ADR-0060) and Engagement's like and comment events (ADR-0061). ADR-0029 left open whether notification history is stored and how SSE replays missed events. What does Notification send for each event, and are notifications stored?

## Decision Drivers

* Uploaders reliably learn whether their video is ready or failed
* No email spam for every like or comment
* Notifications missed while offline shouldn't be lost
* Idempotent handling of redelivered events (ADR-0035)

## Considered Options

* A routing table (email for outcomes, SSE for engagement)
* Everything over both channels
* The routing table plus a stored in-app inbox
* The routing table plus per-user notification preferences

## Decision Outcome

Chosen option: "The routing table plus a stored in-app inbox".

**Routing:**

| Event | Email | In-app (inbox + SSE) | Recipient |
|---|---|---|---|
| `video.video-ready.v1` | yes | yes | video owner |
| `video.video-processing-failed.v1` | yes | yes | video owner |
| `engagement.comment-added.v1` | no | yes | video owner, unless they wrote the comment |
| `engagement.video-liked.v1` | no | yes | video owner, unless it's their own like |
| `engagement.comment-deleted.v1`, `engagement.video-unliked.v1` | no | no | nobody |

**Inbox:**

* Every in-app notification is stored in Notification's database (ADR-0029) before it is pushed over SSE. The inbox insert is idempotent through a unique constraint on (source event ID, recipient) (ADR-0035).
* Notification exposes an inbox API through the gateway: list notifications, unread count, mark as read.
* SSE pushes each new inbox item to connected sessions. On reconnect, the client catches up from the inbox (the SSE event ID is the inbox item ID, so `Last-Event-ID` works), which settles SSE replay.
* The inbox API works for bearer clients too, so mobile and tools can see notifications without SSE.
* Email follows ADR-0035's record-after-send rule, independently of the inbox.

Open (separate decisions): SSE fan-out across Notification instances; inbox retention; how Notification gets recipients' email addresses (user events from Identity); notification text and templates; batching likes; per-user preferences later.

### Consequences

* Good, because missed notifications survive and SSE replay comes for free.
* Good, because email is kept for the outcomes users wait for.
* Good, because bearer clients get notifications through the inbox API.
* Bad, because Notification gains an HTTP API and more storage.
* Bad, because a popular video creates many inbox rows (one per like), so retention or batching will matter.
* Neutral, because Notification now needs each video's owner from Video's events and email addresses from Identity.

## Pros and Cons of the Options

### Routing table only

* Good, because it's simple and avoids email spam.
* Bad, because offline users miss engagement notifications.

### Everything over both channels

* Good, because it's the simplest rule.
* Bad, because it sends an email for every like, which needs preferences to fix.

### Routing table plus inbox

* Good, because nothing is lost and SSE replay is solved.
* Bad, because it adds an API and storage.

### Routing table plus preferences

* Good, because it's realistic.
* Bad, because it's a settings feature with little event-driven learning.
