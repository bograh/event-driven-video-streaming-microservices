---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Account deletion stays immediate, with no grace period

## Context and Problem Statement

ADR-0066 left open whether a user deletion can be undone during a grace period. Identity deletes immediately today (ADR-0122).

## Considered Options

* Immediate
* Soft delete for N days, then publish `user-deleted`

## Decision Outcome

Chosen option: "Immediate". Bernard accepted the recommendation. Deleting an account deletes it and publishes `user-deleted` at once; it can't be undone.

### Consequences

* Good, because nothing changes in Identity
* Bad, because a mistaken deletion is permanent
