---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Phase 3 scope: video outcomes, comments and likes, deletions, a welcome email and email verification

## Context and Problem Statement

ADR-0063 fixes Notification's routing for video outcomes, comments and likes. ADR-0126 adds its reaction to user deletion. ADR-0113 deferred email verification until Notification exists. What else does phase 3 handle?

## Considered Options

* `video-deleted`
* A welcome email on `user-registered`
* Email verification

## Decision Outcome

All three are in scope. Bernard chose the welcome email and email verification in addition to the recommendation (`video-deleted` only).

* **`video-deleted`:** Notification deletes inbox items about the video, and marks it deleted in any video data it keeps (ADR-0047, ADR-0127).
* **Welcome email:** Notification emails a new user on `identity.user-registered.v1`. It's a fresh-only side effect with a cutoff (ADR-0125).
* **Email verification:** Identity changes too. This supersedes ADR-0113's "no verification" outcome. The flow (how Identity asks for the email, the token, expiry, and what an unverified user can do) is decided in its own ADRs.

### Consequences

* Good, because Notification reacts to every user and video lifecycle event, and email verification closes the gap ADR-0113 accepted
* Bad, because phase 3 grows a lot, and Identity is reopened
* Neutral, because adding the verified flag to the user contract is a non-breaking change (ADR-0113)
