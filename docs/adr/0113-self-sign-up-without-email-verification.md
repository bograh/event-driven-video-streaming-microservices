---
status: accepted (no-verification outcome superseded by ADR-0131)
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Self sign-up through Identity, with no email verification until Notification exists

## Context and Problem Statement

Phase 2 builds Identity (ADR-0015, ADR-0072). Users need accounts. Email is sent by Notification (ADR-0063), which arrives in phase 3. ADR-0064 left open whether the email-verification state is part of the user state. How do users get accounts in phase 2?

## Considered Options

* Self sign-up, no verification
* Self sign-up, Identity emails a verification link itself
* Self sign-up, with an `email_verified` flag added to the user state now
* Seeded users only

## Decision Outcome

Chosen option: "Self sign-up, no verification". Bernard accepted the recommendation.

* Identity serves a registration page. A new account is active immediately.
* The user state carries no verification flag. Email verification is a later ADR, once Notification can send the email.

### Consequences

* Good, because sign-up works end to end with no dependency on phase 3
* Good, because Identity doesn't send email, so the Notification boundary holds
* Bad, because anyone can register any email address, including one they don't own
* Neutral, because adding verification later adds a field to the user contract, which is a non-breaking change

## Other options

* **Identity sends the email:** Identity would duplicate Notification's job and its SMTP setup.
* **Flag now, flow later:** the flag would sit unused and always false for a whole phase.
* **Seeded users only:** simplest, but there would be no real sign-up flow to learn from.
