---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Unverified users can sign in and read, but can't upload, comment or like

## Context and Problem Statement

With email verification (ADR-0132), what can a user do before verifying?

## Considered Options

* Sign in and read, but no writes
* No sign-in until verified
* No restriction; only a flag

## Decision Outcome

Chosen option: "Sign in and read, but no writes". Bernard accepted the recommendation.

* An unverified user can sign in, browse, manage their own account and ask for a new verification link.
* Creating content is refused until the address is verified: uploads, comments and likes.
* The user state carries `email_verified`. Where the check runs is a separate decision.

### Consequences

* Good, because new users can look around straight away, and verification still means something
* Bad, because a check is needed wherever content is created
