---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Notification uses separate consumer groups for inbox items and for email

## Context and Problem Statement

Some events lead to both an inbox item and an email (ADR-0063). When SMTP is down, the email breaker opens and pauses partitions (ADR-0036). How are the two effects split?

## Considered Options

* Two consumer groups per topic, one per effect
* One group that writes the inbox item, then sends the email
* An inbox group that also writes an email job row, plus a worker that sends queued emails

## Decision Outcome

Chosen option: "Two consumer groups per topic". Bernard accepted the recommendation.

* Topics that cause both effects are read by `notification-inbox` and `notification-email`. Each has its own breaker, pausing, inbox table rows (ADR-0035) and DLT and redrive topics (ADR-0055, ADR-0056).
* Email-only events (the welcome and verification emails) are read only by the email group; inbox-only events only by the inbox group.
* A sent email is recorded in its own table, unique on (source event ID, recipient, kind).

### Consequences

* Good, because an SMTP outage never delays in-app notifications, and each effect fails, retries and replays on its own
* Bad, because the shared topics need twice the DLT and redrive topics, and each event is read twice
