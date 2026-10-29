---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Five-minute access tokens, rotating eight-hour refresh tokens, and a 30-minute BFF session idle timeout

## Context and Problem Statement

Bearer tokens can't be revoked before they expire (ADR-0028), and a removed role stays in issued tokens until they expire (ADR-0058). How long do tokens live, how is refresh handled, and do role changes revoke anything?

## Considered Options

* 5-minute access tokens, rotating refresh tokens, no active revocation
* 15-minute access tokens, rotating refresh tokens
* 5-minute access tokens, and Identity revokes a user's authorizations when their roles change

## Decision Outcome

Chosen option: "5-minute access tokens, rotating refresh tokens, no active revocation". Bernard accepted the recommendation.

* Access tokens live 5 minutes. ID tokens live 5 minutes too.
* Refresh tokens live 8 hours and are rotated on every use. Spring Authorization Server rejects a reused refresh token (`reuseRefreshTokens=false`).
* The gateway's BFF session expires after 30 minutes idle. The gateway refreshes the access token when it has expired.
* Role changes take effect at the next refresh, within 5 minutes. Nothing is actively revoked. This settles ADR-0058's open question for now.
* Deleting an account (ADR-0122) removes the user's stored authorizations, so its refresh tokens stop working.

### Consequences

* Good, because a removed role or deleted user loses API access within minutes
* Good, because refresh-token rotation limits the damage of a stolen refresh token
* Bad, because clients refresh often
* Bad, because there's a window of up to 5 minutes after a role change
