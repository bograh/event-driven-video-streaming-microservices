---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Single public origin: Identity's OAuth2/OIDC endpoints are routed through the gateway

## Context and Problem Statement

With the BFF (ADR-0019), the browser is redirected to Identity's authorization endpoint and login page. ADR-0017 left open whether Identity is reached through the gateway or exposed on its own origin.

## Considered Options

* Identity on its own public origin
* Everything through the gateway on one origin

## Decision Outcome

Chosen option: "Everything through the gateway on one origin". The gateway is the only publicly exposed component. Identity's OAuth2/OIDC, login and discovery endpoints are routed to Identity by path through the gateway.

Requirements that follow from this:

* Identity's issuer URL is the public gateway URL (plus a path prefix, if one is used), and must match what the gateway, as OAuth2 client, expects
* The gateway forwards `X-Forwarded-*` headers, and Identity is configured to trust them, so that generated redirect URLs and the issuer use the public origin
* The gateway's session cookie and Identity's login session cookie use different names and/or paths, so they do not overwrite each other
* The gateway uses Identity's internal address for back-channel calls (token endpoint, JWKS), while front-channel redirects use the public origin

### Consequences

* Good, because ADR-0017's network-isolation rule holds strictly: only the gateway is exposed
* Good, because there is a single origin for the SPA, with no cross-origin auth redirects or CORS for login
* Bad, because proxying an authorization server is fiddly. Issuer, forwarded-header and cookie misconfiguration causes redirect loops or `invalid issuer` errors, so this needs early end-to-end tests.
* Bad, because the gateway is now in the critical path for login as well as API calls

## Pros and Cons of the Options

### Identity on its own origin

* Good, because it is the standard IdP topology with a simple issuer, and cookies cannot collide
* Bad, because two components are publicly exposed, and login redirects cross origins
