---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Users sign in with their email address; passwords have at least 12 characters

## Context and Problem Statement

Identity stores users and their passwords (ADR-0015). What do users sign in with, and what password rule applies?

## Considered Options

* Email, and a 12-character minimum password
* A unique username, plus an email

## Decision Outcome

Chosen option: "Email, and a 12-character minimum password". Bernard accepted the recommendation.

* The email is the unique login, compared case-insensitively and stored lower-cased.
* The display name is separate, required, at most 50 characters, and not unique.
* Passwords have 12 to 128 characters, with no composition rules. They are hashed with Spring Security's default delegating encoder (bcrypt).
* There's no account lockout or login rate limiting in phase 2.

### Consequences

* Good, because users have one identifier to remember, and the length rule follows current NIST guidance
* Bad, because without lockout or rate limiting, online password guessing isn't throttled
