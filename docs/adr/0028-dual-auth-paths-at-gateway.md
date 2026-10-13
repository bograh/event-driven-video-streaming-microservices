---
status: accepted
date: 2026-10-13
decision-makers: Bernard Ograh
supersedes: ADR-0019
---

# Two auth paths at the gateway: BFF session for the browser, bearer tokens for mobile and tools

## Context and Problem Statement

ADR-0019 chose the BFF pattern for the browser SPA and rejected supporting both BFF sessions and bearer tokens. Since then, a mobile client has been planned (ADR-0027). Native mobile apps normally act as public OAuth2 clients using authorization code + PKCE: they keep tokens in the OS keychain/keystore and send `Authorization: Bearer` headers, and they cannot use the browser cookie flow well. ADR-0019 also noted that testing with API tools is awkward with cookie-only auth. We need to decide whether to support bearer tokens and when.

## Decision Drivers

* A mobile client is planned
* Make testing with API tools and scripts easy, without the cookie login
* Keep tokens out of browser JavaScript (still applies to the SPA)
* Learning value: both the BFF and the resource-server patterns
* Security and test cost of having two auth paths

## Considered Options

* Defer: BFF only now, add bearer support in a later ADR when mobile arrives
* Design for both now, build only the BFF path
* Build both paths now

## Decision Outcome

Chosen option: "Build both paths now". The gateway accepts two authentication mechanisms, and both end up at the same point: a validated identity that the gateway turns into the forwarded identity headers (ADR-0017).

1. **BFF session (browser SPA):** unchanged from ADR-0019. The gateway is a confidential OAuth2 client of Identity, runs authorization code + PKCE, keeps tokens server-side in the session store (ADR-0020), and gives the browser only an `HttpOnly`, `Secure`, `SameSite` session cookie. CSRF protection applies to this path.
2. **Bearer token (mobile app, API tools, scripts):** the gateway also acts as an OAuth2 resource server. It validates JWT access tokens issued by Identity in the `Authorization: Bearer` header (signature through Identity's JWKS, issuer, audience, expiry). This path is stateless and has no cookies, so CSRF protection does not apply.

The browser SPA still uses only the BFF path, so tokens still never reach browser JavaScript.

The following are separate decisions: which OAuth2 clients are registered in Identity and with which grants (for example, a public mobile client with PKCE, and how tools get tokens), token lifetimes and refresh-token rotation, how the gateway handles a request that carries both a session cookie and a bearer token, and how bearer clients get real-time notifications (ADR-0027 limits SSE to BFF sessions; mobile push is a later ADR).

### Consequences

* Good, because the mobile client is supported from the start, with no gateway auth rework later
* Good, because API tools and scripts can call the API with a bearer token, which fixes the testing awkwardness noted in ADR-0019
* Good, because it teaches both the BFF pattern and the OAuth2 resource-server pattern
* Good, because downstream services are not affected: they still only see the identity headers
* Bad, because there are two auth paths to build, secure and test, and every protected route must be tested with both
* Bad, because the gateway's security configuration is more complex: it needs CSRF for cookie requests but not for bearer requests, and a clear rule for which mechanism applies to a request
* Neutral, because bearer tokens held by clients cannot be revoked before they expire unless short lifetimes or introspection are used (a separate decision)

## Pros and Cons of the Options

### Defer

* Good, because there is the least work now and one auth path to secure
* Bad, because the gateway's auth would need rework when mobile arrives, and testing with API tools stays awkward

### Design for both, build BFF only

* Good, because adding bearer support later is cheap, with only one path to secure now
* Bad, because testing with API tools stays awkward until the bearer path is built

### Build both now

* Good, because mobile and API tools are supported from the start
* Bad, because two auth paths need to be secured and tested from the start
