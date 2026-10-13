---
status: superseded by ADR-0028
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Backend-for-Frontend (BFF) pattern at the gateway for the browser SPA

## Context and Problem Statement

The primary client is a browser SPA (ADR-0018). Identity is an OAuth2/OIDC provider (ADR-0015), and the gateway validates tokens (ADR-0017). We need to decide how the SPA obtains and uses tokens.

## Decision Drivers

* Keep tokens away from browser JavaScript (XSS)
* Follow current IETF guidance for browser-based OAuth2 apps
* Learning value

## Considered Options

* BFF at the gateway
* SPA as a public client with authorization code + PKCE (bearer tokens in the browser)
* Both

## Decision Outcome

Chosen option: "BFF at the gateway". The gateway is a confidential OAuth2 client of Identity. It runs the authorization code flow (with PKCE), stores access and refresh tokens server-side, and gives the browser only an `HttpOnly`, `Secure`, `SameSite` session cookie. On each API request, the gateway resolves the session, refreshes the access token if needed, validates it, and forwards identity headers to downstream services (ADR-0017).

The following are separate decisions: the session store, how Identity's login pages are reached by the browser, and the details of CSRF protection.

### Consequences

* Good, because tokens never reach the browser, which shrinks the XSS impact to session riding instead of token theft
* Good, because the SPA needs no OAuth2 library, only cookies
* Bad, because the gateway becomes stateful and needs a shared session store
* Bad, because CSRF protection is required, since cookies are sent automatically
* Bad, because testing with API tools and scripts is more awkward: they must go through the cookie-based login, or a test-only path is needed. That is a separate decision.

## Pros and Cons of the Options

### SPA public client with PKCE

* Good, because the gateway is stateless, and API tools support it directly
* Bad, because tokens live in browser JavaScript, and refresh-token handling in the browser is risky

### Both

* Good, because it is flexible for the SPA as well as tools and machines
* Bad, because there are two auth paths to build, secure and test
