# Phase 2 — Identity and auth: design

**Status:** draft for review · **Date:** 2026-10-29 · **Decision-maker:** Bernard Ograh

**Builds on:** the architecture spec (`2026-10-22-event-driven-video-streaming-architecture-design.md`, §4) and ADRs 0001–0112. The phase 2 decisions are ADRs 0113–0124. The earlier decisions it relies on most are 0015, 0017, 0020, 0021, 0028, 0058, 0064 and 0065.

## 1. Scope

Phase 2 replaces the gateway's stub identity with real authentication:

* **Identity:** a Spring Authorization Server that holds users and roles. It offers:
  * sign-up (ADR-0113), login and device approval pages (ADR-0120);
  * account endpoints (ADR-0122);
  * a seeded first admin (ADR-0058);
  * user events and the `identity.user-state.v1` state topic (ADR-0064, ADR-0065).
* **Gateway:** both auth paths (ADR-0028), sharing one validated identity:
  * the BFF session in Redis (ADR-0020), with CSRF (ADR-0118);
  * bearer JWTs (ADR-0115).

  It also enforces `admin` on `/admin/**` (ADR-0058) and rejects requests that carry both credentials (ADR-0117).
* **Removal:** the stub identity is removed. The dev profile keeps only the HLS test player.
* **End-to-end:** the pipeline test signs in through the device flow (ADR-0114).

Out of scope:

* email verification (ADR-0113);
* the user-deletion cascade in other services (phase 5, ADR-0066);
* a mobile client (ADR-0114);
* signing-key rotation (ADR-0121);
* lockout and rate limiting (ADR-0124);
* any consumer of the user topics (Notification in phase 3, Engagement in phase 4).

## 2. Work breakdown

| Sub-phase | Delivers | Plan |
|---|---|---|
| **2a** | The user contracts and topics. The **Identity** service: users, the authorization server, pages, account API, admin seed, outbox events, image, CI and compose service. | `2026-10-29-phase-2a-identity-service.md` |
| **2b** | The **gateway**: the `/auth/**` route, the BFF session, bearer validation, CSRF, the both-credentials rule, `/admin/**`, `/login` and `/logout`. It also removes the stub, and updates compose and the end-to-end test. | `2026-10-29-phase-2b-gateway-auth.md` (written after 2a merges) |

Each sub-phase has its own plan, branch and PR. 2b depends on 2a.

## 3. Contracts and topics (2a)

### 3.1 `contracts/proto/streaming/identity/v1/user.proto`

* `message User` holds the full state (ADR-0064):

  | Field | Type | Notes |
  |---|---|---|
  | `user_id` | string | UUID |
  | `email` | string | lower-cased (ADR-0124) |
  | `display_name` | string | |
  | `roles` | repeated string | lower-case, always includes `user` (ADR-0115) |
  | `version` | int64 | |
  | `created_at` | `google.protobuf.Timestamp` | |
  | `updated_at` | `google.protobuf.Timestamp` | |

* Each event message wraps the state, one per topic (ADR-0031):
  * `UserRegistered { User user = 1; }`
  * `UserDetailsChanged { User user = 1; }`: the email, display name or roles changed.
  * `UserDeleted { User user = 1; }`: the final state, with its version bumped.
* The state topic's value is a bare `User`. A deletion writes a null value (a tombstone).

### 3.2 Topics (added to `topics.conf`)

| Topic | Settings |
|---|---|
| `identity.user-registered.v1` | 3 partitions, `retention.ms=604800000` |
| `identity.user-details-changed.v1` | 3 partitions, `retention.ms=604800000` |
| `identity.user-deleted.v1` | 3 partitions, `retention.ms=604800000` |
| `identity.user-state.v1` | 3 partitions, `cleanup.policy=compact,delete.retention.ms=86400000,min.compaction.lag.ms=0` |

All are keyed by user ID (ADR-0033). There are no consumers yet, so there are no DLT or redrive topics. They come with each consumer's phase.

## 4. Identity service (2a)

### 4.1 Build

* `identity/` is a Spring Boot 4.1.2 web MVC application on Java 25 (ADR-0039). Its starters are:
  * `oauth2-authorization-server`, `security`, `thymeleaf`, `validation`;
  * `jdbc`, `flyway`, `kafka`;
  * `actuator`, `opentelemetry`.
* It uses `messaging` and `contracts` like Video. Package root: `com.bograh.streaming.identity`.
* It listens on port 8080 with `server.servlet.context-path=/auth` (ADR-0119). It sets `server.forward-headers-strategy=framework`, so the `X-Forwarded-*` headers the gateway sends are honoured.

### 4.2 Data (`identity` database, Flyway)

* **`users`:**
  * `id uuid` primary key;
  * `email text` unique, lower-cased;
  * `display_name text`;
  * `password_hash text`;
  * `roles text[]`;
  * `version bigint`;
  * `created_at`, `updated_at`.
* **Spring Authorization Server's tables:** `oauth2_authorization` and `oauth2_authorization_consent`, the standard schema adapted to Postgres (`text` for blobs). Authorizations are stored with `JdbcOAuth2AuthorizationService`, because:
  * the device flow and refresh rotation need server-side state;
  * deleting an account deletes the user's authorizations (ADR-0116).
* **Messaging:** the library migrates its outbox and inbox itself (ADR-0087).
* **Deletion:** deleting an account **hard-deletes** the `users` row. The final state is in the `UserDeleted` event, and no deleted user's PII stays in Identity.

### 4.3 Users, passwords and roles

* **Principal:** login is by email (ADR-0124). The `UserDetailsService` loads by email but returns the **user ID** as the username. So the principal name, the authorization's `principal_name` and the token's `sub` are all the user ID.
* **Roles:** every user has `user`. The admin seed adds `admin`. Roles become authorities `ROLE_user` and `ROLE_admin` inside Identity.
* **Admin seed:** at startup, if `streaming.identity.admin.email` is set and no user has that email, Identity creates it with the roles `user` and `admin`. The password comes from `streaming.identity.admin.password`, and the event is `UserRegistered` (ADR-0058). If the user already exists, nothing happens. An existing user is never promoted.

### 4.4 Authorization server

* **Issuer:** `streaming.identity.issuer`, set explicitly. Locally it's `http://localhost:8081/auth`. Tokens carry this issuer whichever host the request came in on (ADR-0119).
* **Endpoints:** Spring Authorization Server's defaults, under the context path:
  * `/auth/oauth2/authorize`, `/auth/oauth2/token`, `/auth/oauth2/jwks`;
  * `/auth/oauth2/device_authorization`, `/auth/oauth2/device_verification`;
  * `/auth/.well-known/openid-configuration`;
  * `/auth/connect/logout`, `/auth/userinfo`.
* **Clients** are registered in memory from `streaming.identity.clients` (ADR-0114). Neither client requires a consent screen, because both are first-party.

  | Client | Settings |
  |---|---|
  | `gateway` | confidential; redirect URI `http://localhost:8081/login/oauth2/code/identity`; post-logout redirect URI `http://localhost:8081/`; PKCE required |
  | `cli` | public; device code grant only, so no refresh tokens; scope `profile` only, since `openid` isn't allowed on the device grant (ADR-0114) |

* **Tokens (ADR-0116):**
  * access tokens are self-contained JWTs that live 5 min;
  * ID tokens live 5 min;
  * refresh tokens live 8 h and are not reused;
  * the device code lives 10 min.
* **Claims (ADR-0115):** a token customizer adds `roles` to access tokens and ID tokens. It reloads the roles from `users` for each token, so a refresh picks up role changes. Token requests for a user that no longer exists fail with `invalid_grant`.
* **Signing (ADR-0121):** an RSA key from `streaming.identity.signing-key.location` (PKCS#8 PEM) and `.id`, signed with RS256. A dev key pair lives in `deploy/compose/identity/dev-signing-key.pem`, and the test resources have their own.

### 4.5 Pages (ADR-0120)

| Path | Purpose |
|---|---|
| `GET/POST /auth/login` | Login form (email, password). Spring Security's form login, with a custom page. |
| `GET/POST /auth/register` | Registration form (email, display name, password, confirm). On success the user is signed in and redirected to the saved request, or to `/auth/welcome` (a simple page) if there is none. |
| `GET /auth/activate` | Device-code entry (the device flow's verification URI). It posts to `/auth/oauth2/device_verification`. |
| `GET /auth/activated` | Device-code success page. |

* Identity's own session cookie is `IDENTITY_SESSION` with path `/auth` (ADR-0119). It's an in-memory servlet session, because Identity runs as a single instance in phase 2.
* The forms use Spring Security's CSRF tokens.

### 4.6 Account API (ADR-0122)

These are JSON endpoints under `/auth/account`. They read the caller from `X-User-Id`, which only the gateway sets (ADR-0017). A missing header gets `401`, and an unknown user gets `404`. Errors are RFC 9457 problem details.

| Method | Body | Effect |
|---|---|---|
| `GET` | | `{ id, email, displayName, roles }` |
| `PATCH` | `{ email?, displayName? }` | Validates like registration. An email taken by another user gets `409`. If anything changed, the version is bumped and `UserDetailsChanged` and the state record are written. A no-op patch doesn't bump the version. |
| `DELETE` | | `204`. In one transaction: bumps the version, writes `UserDeleted` with the final state and a state tombstone, deletes the user's `oauth2_authorization` rows, and deletes the user row. |

### 4.7 Security filter chains

1. **The authorization server's endpoints:**
   * the OIDC configuration and the device flow;
   * unauthenticated HTML requests are redirected to `/auth/login`.
2. **`/auth/account/**` (the JSON API):**
   * stateless, no CSRF;
   * the security filter chain permits all, and the `X-User-Id` check happens in the controller.
3. **Everything else:**
   * login, registration, the device-code entry page, static assets and actuator health are permitted;
   * anything else, such as `/auth/welcome` and `/auth/activated`, needs Identity's login session.

### 4.8 Events (ADR-0034, ADR-0064, ADR-0065)

| Change | Written in the same transaction |
|---|---|
| Registration, or the admin seed | `UserRegistered` and the state record |
| A PATCH that changes something | `UserDetailsChanged` and the state record |
| Deletion | `UserDeleted` and a tombstone on `identity.user-state.v1` |

## 5. Gateway (2b)

### 5.1 Build

* It adds the `oauth2-client`, `oauth2-resource-server`, `security` and `session-data-redis` starters (reactive).
* It stays on Boot 4.0.9 and Spring Cloud 2025.1.4 (ADR-0106).

### 5.2 Routes

| Route | Target | Auth |
|---|---|---|
| `/auth/**` | Identity (`http://identity:8080`), path unchanged, with `X-Forwarded-*` | `/auth/account/**` requires authentication. Everything else under `/auth/**` is public. |
| `/videos/**`, `/me/videos/**` | Video | Public for `GET /videos/**`, otherwise authenticated (architecture spec §4.3, ADR-0075) |
| `/media/**` | storage | public |
| `/admin/**` | (Operations, phase 5) | `admin` role. Until phase 5 it answers `404` after the role check. |
| `/login`, `/logout`, `/login/oauth2/code/identity` | the gateway itself | ADR-0123 |

The `/auth/**` route gets its own breaker, with the ADR-0110 defaults.

### 5.3 One validated identity

* **Bearer:** the JWT is validated with Identity's JWKS (internal URI), checking:
  * the issuer equals `streaming.gateway.auth.issuer`;
  * `aud` includes one of `streaming.gateway.auth.audiences` (`[cli]`);
  * `exp` and `nbf`, with 60 s clock skew.
* **BFF:**
  * `oauth2Login` uses the registration `identity` (client `gateway`), with PKCE. The authorization URI is the public one, and the token and JWKS URIs are internal.
  * The authorized client lives in the Redis session.
  * On each authenticated request, the gateway asks the authorized-client manager for a current access token, refreshing it if expired, and decodes it with the same JWT decoder.
  * If the refresh fails, the session is invalidated and the request gets `401`.
* **Both paths** then produce the same principal: `sub` and `roles` from the access token. This becomes `X-User-Id` and `X-User-Roles`, after the existing strip filter (ADR-0115).

### 5.4 Rules

* **Both credentials:** `SESSION` cookie + `Authorization: Bearer` → `400` before authentication (ADR-0117).
* **Unauthenticated protected request:** `401` problem+json, with no redirect. Wrong role gets `403` (ADR-0123).
* **CSRF:**
  * `CookieServerCsrfTokenRepository` applies to session requests on unsafe methods;
  * bearer requests are exempt;
  * the session cookie is `SESSION`, `HttpOnly`, `SameSite=Lax`, with `Secure` from configuration (off locally); its idle timeout is 30 min (ADR-0116, ADR-0118).
* **Logout:** `POST /logout` → OIDC RP-initiated logout at `/auth/connect/logout`, then back to `/`.

### 5.5 Stub removal

* The following are deleted: `DevIdentityFilter`, `DevIdentityConfiguration`, `DevIdentityProperties`, the dev-identity config, and the `X-Dev-User` header support.
* The profile guard test now covers only the player.

## 6. Local stack, testing and CI

* **Compose:**
  * an `identity` service under the `apps` profile; it needs postgres, kafka and kafka-init;
  * it mounts `deploy/compose/identity/` read-only for the dev key;
  * its environment sets `STREAMING_IDENTITY_ISSUER=http://localhost:8081/auth`, the dev client secret, and the dev admin `admin@example.com` with a password that's documented in the compose README;
  * the gateway depends on identity and redis (2b).
* **Identity tests (2a):** Testcontainers (Postgres and Kafka). They cover:
  * registration and its validation;
  * login;
  * the authorization code + PKCE flow, driven with MockMvc;
  * the device flow, end to end at the HTTP level;
  * refresh rotation and reuse rejection;
  * the `roles` claim, and roles reloaded on refresh;
  * the JWKS `kid`;
  * account GET, PATCH and DELETE, including their events, the tombstone and authorization removal;
  * the admin seed, and that a second start is a no-op;
  * the topic manifest test.
* **Gateway tests (2b):**
  * both paths against a stub JWKS and authorization server (WireMock or a test Identity);
  * the both-credentials rule, CSRF, 401 and 403, header stripping and forwarding;
  * refresh failure.
* **End-to-end (2b):** `tests/e2e/pipeline.sh` gets a bearer token. It runs the device flow against Identity through the gateway: it registers a user with a cookie jar, posts the user code, and polls the token endpoint. It also adds a browser-path login check.
* **CI:**
  * `identity.yml` mirrors `video.yml`;
  * the contracts workflow covers the new proto;
  * `pipeline-e2e.yml` also builds identity (2b).

## 7. Details this spec fixes (no ADR needed)

* Deleted users' rows are hard-deleted (§4.2).
* Identity's login session is in memory, as a single instance, in phase 2 (§4.5).
* The admin seed never promotes an existing user (§4.3).
* Registration signs the new user in straight away (§4.5).
* `/admin/**` answers 404 after the role check until Operations exists (§5.2).
