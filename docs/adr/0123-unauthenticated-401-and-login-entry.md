---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Unauthenticated API calls get 401; browser login starts at `/login` and ends at `/logout`

## Context and Problem Statement

On the BFF path, a protected route can answer an unauthenticated request with a redirect to login, or with an error. What does the gateway do, and how does a browser start and end a session?

## Considered Options

* `401` JSON for API calls; login starts at `GET /login`
* A `302` to login for HTML requests and `401` for everything else

## Decision Outcome

Chosen option: "`401` JSON for API calls; login starts at `GET /login`". Bernard accepted the recommendation.

* A protected route with no valid session or token gets `401` `application/problem+json`. API routes never redirect.
* `GET /login` starts the authorization code flow with Identity. After login, the browser returns to `/` (or a same-origin `returnTo` path).
* `POST /logout` (CSRF-protected) ends the gateway session and the session at Identity (OIDC RP-initiated logout), then redirects to `/`.

### Consequences

* Good, because API behaviour is predictable for the SPA and for scripts
* Good, because there's a single, explicit entry point for login
* Bad, because someone browsing straight to a protected API gets a 401, not a login page
