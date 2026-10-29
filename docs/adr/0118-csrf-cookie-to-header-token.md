---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# CSRF on the BFF path: a cookie-to-header token and a `SameSite=Lax` session cookie

## Context and Problem Statement

The BFF session cookie is sent automatically by browsers, so the cookie path needs CSRF protection (ADR-0028). ADR-0028 left the mechanism open.

## Considered Options

* A cookie-to-header token
* `SameSite=Strict` and an `Origin` check only
* A synchronizer token fetched from an endpoint

## Decision Outcome

Chosen option: "A cookie-to-header token". Bernard accepted the recommendation.

* The gateway uses Spring Security's `CookieServerCsrfTokenRepository`. It sets an `XSRF-TOKEN` cookie that JavaScript can read. On unsafe methods (`POST`, `PUT`, `PATCH`, `DELETE`), the client sends the same value back in `X-XSRF-TOKEN`.
* The session cookie is `HttpOnly` and `SameSite=Lax`, and `Secure` everywhere except local HTTP development.
* Bearer requests skip CSRF, because they carry no cookie (ADR-0028, ADR-0117).

### Consequences

* Good, because it's the usual SPA setup, and Spring supports it directly
* Good, because `SameSite=Lax` still allows the top-level redirect back from login
* Bad, because the SPA and scripts must copy the cookie into a header on every unsafe request
