---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The gateway refuses content-creating requests from unverified users, using an `email_verified` claim

## Context and Problem Statement

Unverified users can't upload, comment or like (ADR-0133). Where is that enforced?

## Considered Options

* At the gateway, from a token claim
* In each service, from its own user copy
* The gateway forwards a header and each service decides

## Decision Outcome

Chosen option: "At the gateway, from a token claim". Bernard accepted the recommendation.

* Identity adds the standard OIDC `email_verified` claim to access tokens. The BFF session reads it from the tokens it holds (ADR-0028).
* The gateway answers 403 on the content-creating routes (uploads, comments, likes) when the claim is false, on both auth paths, like the admin check (ADR-0058).
* A user who has just verified gets the new claim at their next token refresh (at most 5 minutes, ADR-0116) or at their next login.

### Consequences

* Good, because the rule lives in one place and services don't change, which matches token validation at the gateway only (ADR-0017)
* Bad, because the claim can be up to 5 minutes stale after verifying
* Bad, because the gateway must know which routes create content
