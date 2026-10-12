---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Primary client is a browser SPA, built later

## Context and Problem Statement

OAuth2 grant types, the gateway's role and how playback is verified all depend on who calls the API.

## Considered Options

* No UI (API tools and scripts only)
* Browser single-page app
* Server-rendered web frontend
* Mobile apps
* Machine-to-machine clients (CLI, scripts)

## Decision Outcome

Chosen option: "Browser single-page app". The SPA is built later and is not part of the current scope. Until it exists, the backend is exercised with API tools and automated tests.

### Consequences

* Good, because there is one client type to design auth for. The browser-app OAuth2 options are authorization code + PKCE, with or without a BFF, and that choice is a separate decision.
* Good, because the backend can be built and tested independently of any frontend
* Bad, because without the SPA, the interactive login flow has to be exercised with an API tool that supports authorization code + PKCE, or with a test harness
* Bad, because HLS playback must be verified with a standalone player until the SPA exists. The tool for this is a separate decision.
* Neutral: CORS and cookie settings must anticipate a browser origin
