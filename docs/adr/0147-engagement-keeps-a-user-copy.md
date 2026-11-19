---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Engagement keeps a copy of users for authors' display names

## Context and Problem Statement

Comments show their author's display name. Where does Engagement get it?

## Considered Options

* A copy of users from `identity.user-state.v1`
* A snapshot of the name stored with each comment

## Decision Outcome

Chosen option: "A copy of users". Bernard accepted the recommendation.

Engagement reads `identity.user-state.v1` from offset 0 and keeps each user's ID, display name and version, with version-kept tombstones (ADR-0127). Comments are shown with the current name. Its reaction consumers wait for the copy to catch up (ADR-0137).

### Consequences

* Good, because renames show on every comment, and the copy also tells Engagement which users are deleted
* Bad, because one more consumer and table, and reads join comments to users
