# Phase 2b — Gateway auth Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the gateway's stub identity with real authentication (spec `docs/superpowers/specs/2026-10-29-phase-2-identity-and-auth-design.md` §5 and §6). The gateway gets:

* an `/auth/**` route to Identity;
* a BFF session in Redis, and bearer JWTs, ending in one validated identity;
* CSRF protection, the both-credentials rule, `/admin/**`, `/login` and `/logout`.

The stub is removed, and the end-to-end test signs in for real.

**Architecture:**

* Spring Security WebFlux, in one `SecurityWebFilterChain`:
  * `oauth2Login`, with registration `identity`, PKCE, and authorized clients stored in the `WebSession`, which Spring Session keeps in Redis;
  * `oauth2ResourceServer` with JWTs.
* A filter before authorization turns a BFF login into the session's current access token (refreshed when expired) and decodes it. Both paths therefore authorize with a `JwtAuthenticationToken` built from `sub` and `roles`.
* A global gateway filter forwards that token as `X-User-Id` and `X-User-Roles`, after the strip filter.

**Tech Stack:**

* Boot 4.0.9 with Spring Cloud 2025.1.4 (ADR-0106) and Spring Security 7.0.
* New starters: `security-oauth2-client`, `security-oauth2-resource-server`, `session-data-redis`, `data-redis-reactive`.
* Tests use Testcontainers Redis 8.10.2, a fake Identity (reactor-netty) that serves JWKS and the token endpoint, and test tokens signed with a generated RSA key.

## Global Constraints

* **Properties** are under `streaming.gateway.auth`:

  | Property | Default |
  |---|---|
  | `issuer` | `http://localhost:8081/auth` |
  | `identity-uri` | `http://localhost:8080` (compose sets `http://identity:8080`) |
  | `client-id` | `gateway` |
  | `client-secret` | `dev-gateway-secret` |
  | `bearer-audiences` | `[cli]` |
  | `clock-skew` | `60s` |

* **Endpoints:**
  * Back-channel calls use the identity URI plus `/auth/oauth2/token` and `/auth/oauth2/jwks`.
  * The authorization URI and end-session endpoint are the issuer plus `/oauth2/authorize` and `/connect/logout`.
* **Validation:**
  * Bearer tokens are checked for the issuer, timestamps (60 s skew) and `aud` ∩ `bearer-audiences`.
  * Session access tokens are checked for the issuer, timestamps and `aud` containing `gateway`.
  * Roles come from the `roles` claim and become authorities `ROLE_<role>`.
* **Route rules (spec §5.2):**
  * `/auth/account/**` needs authentication; the rest of `/auth/**` is public.
  * `GET` and `HEAD` on `/videos/**` and `/media/**` are public.
  * `/admin/**` needs `ROLE_admin`, then answers 404 until phase 5.
  * Everything else needs authentication.
* **Errors:**
  * `401` and `403` are problem+json, with no redirects (ADR-0123).
  * A `SESSION` cookie together with `Authorization: Bearer` gets `400` (ADR-0117).
* **CSRF (ADR-0118):**
  * `CookieServerCsrfTokenRepository.withHttpOnlyFalse()` with the plain (non-XOR) request handler.
  * It's required on unsafe methods only when the request carries the `SESSION` cookie, and never on `/auth/**` except `/auth/account/**`.
  * A filter subscribes to the token, so the `XSRF-TOKEN` cookie is issued.
* **Session:**
  * The cookie is `SESSION`, `HttpOnly`, `SameSite=Lax`, with `Secure` from `server.reactive.session.cookie.secure` (off locally).
  * The timeout is 30 min (ADR-0116).
* **Login and logout:**
  * `GET /login?returnTo=/path` stores a same-origin `returnTo` and redirects to `/oauth2/authorization/identity`. After login the browser goes to `returnTo`, or `/`.
  * `POST /logout` uses OIDC RP-initiated logout, then goes to `{baseUrl}/`.
* **Refresh failure:** if refreshing the session's token fails, the session is invalidated and the request gets `401`.

## Tasks

### Task 1: Dependencies, properties and the Identity route

- [ ] Add the starters to `pom.xml`, `AuthProperties`, and the `/auth/**` route with an `identity` breaker and `/fallback/identity`.

### Task 2: Security chain

- [ ] Add `SecurityConfiguration` (chain, client registration, authorized-client repository and manager, decoders).
- [ ] Add `ProblemEntryPoints`, `BothCredentialsFilter`, `CsrfCookieFilter`, `SessionAccessTokenFilter`, and `LoginRoutes` (`/login` and the return-to success handler).

### Task 3: Forward the identity, remove the stub

- [ ] Add `ForwardIdentityFilter`.
- [ ] Delete the `DevIdentity*` classes and their configuration and tests.
- [ ] The profile guard covers only the player.

### Task 4: Tests

- [ ] Test support: Redis container, `TestTokens`, `FakeIdentity`, and bearer helpers in `GatewayTest`.
- [ ] Bearer path: forwarding, wrong audience, issuer or expiry, spoofed headers, optional identity on public routes.
- [ ] `/admin/**`: user and admin tokens.
- [ ] Both credentials: rejected.
- [ ] BFF path:
  * the login redirect carries PKCE;
  * the callback creates a session, which forwards identity;
  * CSRF is enforced;
  * a refresh picks up new roles;
  * a failed refresh gets 401 and ends the session;
  * logout.
- [ ] `/auth/**`: routed with `X-Forwarded-*`, and `/auth/account` needs authentication.
- [ ] Existing route tests send bearer tokens on protected calls.

### Task 5: Compose, end-to-end, docs

- [ ] Compose: the gateway depends on identity and redis and gets the auth and Redis environment.
- [ ] `tests/e2e/pipeline.sh` registers a user and gets a `cli` token through the device flow, all through the gateway. It also checks that a request with no token gets 401.
- [ ] Update the gateway README and the compose README.
