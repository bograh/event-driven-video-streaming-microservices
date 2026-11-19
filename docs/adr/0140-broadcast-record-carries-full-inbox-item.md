---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The inbox broadcast record carries the full item, and its reader lives in Notification

## Context and Problem Statement

Every Notification instance reads `notification.inbox-item-created.v1` to push items to the streams it holds (ADR-0067). What does the record carry, and where does the group-less reader live?

## Considered Options

* The full item
* Only the item and recipient IDs

## Decision Outcome

Chosen option: "The full item". Bernard accepted the recommendation.

* The record carries the item's ID, recipient, type, parameters and creation time. The instance holding the recipient's stream pushes it with no database read.
* The group-less reader (direct partition assignment, starting at the latest offset) is written inside Notification. It moves into the Go library (ADR-0073) only if a second service needs it.

### Consequences

* Good, because a push costs no query
* Bad, because the item's parameters, such as comment snippets, are also in this topic for its 6-hour retention (ADR-0078)
