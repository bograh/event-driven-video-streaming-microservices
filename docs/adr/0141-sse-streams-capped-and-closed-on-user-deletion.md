---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Live-push streams close after 15 minutes, close at once when the user is deleted, and are limited to five per user

## Context and Problem Statement

A live-push (SSE) stream is authenticated once, when it opens through the gateway. Access tokens last 5 minutes and sessions idle out after 30 (ADR-0116), so an open stream could outlive its user's login or account. How are streams managed?

## Considered Options

* A time cap, plus closing streams on user deletion
* A time cap only
* No time cap

## Decision Outcome

Chosen option: "A time cap, plus closing streams on user deletion". Bernard accepted the recommendation.

* The server closes each stream after about 15 minutes, and sends a heartbeat comment every 25 seconds.
* The browser reconnects through the gateway, which authenticates it again, and catches up with `Last-Event-ID` (ADR-0138).
* When `user-deleted` is handled (ADR-0126), every instance closes that user's streams.
* A user can hold at most 5 streams per instance; opening another closes the oldest.

### Consequences

* Good, because a stream can't outlive its login by more than 15 minutes, or its account at all
* Bad, because clients reconnect every 15 minutes
