---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Inbox items store a type and parameters, rendered when read, with UUIDv7 IDs

## Context and Problem Statement

ADR-0063 defines the inbox and says the live-push event ID is the item ID, so a reconnect catches up with `Last-Event-ID`. That needs IDs that sort by creation. What does an item store, and how are its IDs made?

## Considered Options

* A type and parameters, with UUIDv7 IDs
* A type and parameters, with a per-recipient sequence
* Rendered text, with UUIDv7 IDs

## Decision Outcome

Chosen option: "A type and parameters, with UUIDv7 IDs". Bernard accepted the recommendation.

* An item stores its type (for example `video-ready`, `comment-added`), its parameters (video ID, actor ID, comment snippet) and its read state. The API renders the text when it is read, using the current title and names from the copies.
* IDs come from Postgres 18 `uuidv7()`. Catch-up returns a recipient's items with an ID after `Last-Event-ID`.
* Concurrent inserts can commit out of ID order, so a catch-up can rarely miss an item. The inbox list still shows it; this is accepted.

### Consequences

* Good, because text changes and renamed videos show up everywhere, and translation stays possible later
* Good, because IDs need no extra locking
* Bad, because reading an item needs the copies, and catch-up is not exact
