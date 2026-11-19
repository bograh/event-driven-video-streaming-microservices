---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Inbox items are kept for 90 days

## Context and Problem Statement

The inbox's unique key on (source event ID, recipient) also stops duplicates (ADR-0035), so items must outlive the 30-day DLT retention, as ADR-0085 requires for inbox tables. How long are items kept?

## Considered Options

* 90 days
* The newest N items per user
* Forever

## Decision Outcome

Chosen option: "90 days". Bernard accepted the recommendation.

* A batched job deletes items older than 90 days, read or unread.
* Items are also deleted when their recipient or video is deleted (ADR-0126, ADR-0131).

### Consequences

* Good, because storage is bounded and a replay can't recreate a purged item
* Bad, because a user's old notifications disappear after 90 days
