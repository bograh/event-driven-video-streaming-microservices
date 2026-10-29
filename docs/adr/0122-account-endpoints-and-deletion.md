---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Identity's account endpoints are under `/auth/account`; deleting an account publishes `user-deleted`

## Context and Problem Statement

Users need to see and change their profile. ADR-0064 defines the `user-registered`, `user-details-changed` and `user-deleted` events, and ADR-0066 plans a full deletion cascade in phase 5. Which account endpoints does Identity offer in phase 2, and where do they live? `/me/videos` already routes to Video.

## Considered Options

* Profile and delete endpoints, under `/auth/account`
* Profile and delete endpoints, under `/me`, routed to Identity
* Profile only; deletion waits for phase 5
* Registration only

## Decision Outcome

Chosen option: "Profile and delete endpoints, under `/auth/account`". Bernard accepted the recommendations.

* `GET /auth/account` returns the user ID, email, display name and roles.
* `PATCH /auth/account` changes the display name and/or email. It publishes `user-details-changed` when something changed.
* `DELETE /auth/account` deletes the user. It publishes `user-deleted` with the final state, writes a tombstone on `identity.user-state.v1` (ADR-0065), and removes the user's OAuth2 authorizations (ADR-0116).
* These are JSON APIs that require authentication. The gateway authenticates them like any API route and forwards identity headers. Identity trusts the headers on these endpoints, like any service (ADR-0017).
* Other services' reactions to `user-deleted` (the cascade, ADR-0066) stay in phase 5.

### Consequences

* Good, because user deletion and tombstones are exercised in phase 2
* Good, because one `/auth/**` route covers all of Identity
* Bad, because until phase 5 a deleted user's videos remain
* Bad, because Identity has two kinds of authentication: its own login session for its pages, and gateway headers for `/auth/account`
