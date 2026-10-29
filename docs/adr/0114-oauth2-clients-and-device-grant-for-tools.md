---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# OAuth2 clients: the gateway BFF client and a CLI client using the device authorization grant

## Context and Problem Statement

ADR-0028 left open which OAuth2 clients Identity registers, with which grants, and how API tools and scripts get bearer tokens. Spring Authorization Server doesn't support the resource-owner password grant, which OAuth 2.1 removes.

## Considered Options

* Tools: the device authorization grant
* Tools: a public client with authorization code + PKCE and a loopback redirect
* Tools: a dev-only client-credentials client that mints tokens for a fixed user
* Clients: register a mobile public client now, or only when mobile is built

## Decision Outcome

Chosen option: "the device authorization grant" for tools, and two clients now. Bernard accepted the recommendations.

| Client ID | Type | Grants | Used by |
|---|---|---|---|
| `gateway` | confidential (`client_secret_basic`) | authorization code + PKCE, refresh token | the BFF session path |
| `cli` | public (no secret) | device code | API tools, scripts, the end-to-end test |

* `gateway` requests the scopes `openid` and `profile`. `cli` requests only `profile`: Spring Authorization Server rejects `openid` on the device grant, which issues no ID token (found while building phase 2a).
* `cli` gets no refresh tokens: Spring Authorization Server doesn't let public clients use them unless they're DPoP-bound. When the 5-minute access token expires (ADR-0116), the user runs the device flow again. Bernard chose this on 2026-10-29, over longer `cli` tokens or custom public-client refresh code.
* With the device flow, the CLI shows a user code. The user approves it in the browser, through the normal login and an Identity device-verification page. The end-to-end test runs the same flow with a cookie jar.
* The mobile public client (authorization code + PKCE, custom-scheme redirect) is registered when a mobile app is built.
* Clients are registered from configuration at startup. The gateway's secret is a dev value in compose and an environment variable elsewhere.

### Consequences

* Good, because tools use a standard grant that Spring Authorization Server supports, with no test-only stub
* Good, because the device flow is the usual pattern for CLIs, and it's worth learning
* Bad, because getting a token from a script takes a login step, so the end-to-end test must script it
* Bad, because tool sessions last only 5 minutes before the device flow must be repeated
* Neutral, because a new client later is a configuration change

## Other options

* **Loopback PKCE:** one flow for mobile and tools, but scripts need a local HTTP listener.
* **Client credentials for a fixed user:** a second stub, which ADR-0072 aims to remove.
