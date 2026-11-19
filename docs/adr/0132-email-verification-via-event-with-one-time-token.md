---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Identity requests verification emails with an event that carries a one-time token

## Context and Problem Statement

Phase 3 adds email verification (ADR-0131). Identity owns accounts, Notification sends all email (ADR-0063), and services talk asynchronously by default (ADR-0026). How does Identity get the verification email sent?

## Considered Options

* An event carrying a single-use token
* An event without a token; Notification asks Identity for a link synchronously
* Identity sends the email itself

## Decision Outcome

Chosen option: "An event carrying a single-use token". Bernard accepted the recommendation.

* On sign-up, and when the user asks for a new link, Identity publishes `identity.email-verification-requested.v1` through the outbox, keyed by user ID. It carries the user ID, the email address, the raw token and its expiry.
* Identity stores only a hash of the token. A token is valid for 24 hours and works once. Requesting a new link invalidates the previous one.
* Notification emails a link to Identity's verification endpoint (under `/auth`, ADR-0119). Verification is a fresh-only side effect (ADR-0125), with the token's own expiry as the cutoff.
* Verifying the address sets `email_verified` on the user and publishes the change in the user state (ADR-0065). Changing the email address clears it and starts a new verification.

### Consequences

* Good, because the flow stays asynchronous and Notification remains the only sender
* Good, because a token leaked from Kafka is useless after 24 hours, and it never reaches Identity's database in plain form
* Bad, because a live secret sits in a Kafka topic, and in its dead-letter topic, until retention expires
