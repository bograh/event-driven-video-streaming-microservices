# Phase 2a — Identity service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the Identity service (spec `docs/superpowers/specs/2026-10-29-phase-2-identity-and-auth-design.md` §3, §4 and §6). It covers:

* user contracts and topics;
* a Spring Authorization Server with sign-up, login and device pages;
* the account API and the admin seed;
* user events through the outbox.

**Architecture:**

* `identity/` is a Spring Boot 4.1.2 web MVC application on Java 25, under the context path `/auth`.
* It stores users in its own Postgres database (`users`, Flyway) and stores OAuth2 authorizations with `JdbcOAuth2AuthorizationService`.
* It registers two clients in memory (`gateway` and `cli`) and signs tokens with an RSA key from a PEM file.
* Every user change writes its event and the full state to `identity.user-state.v1` in the same transaction.

**Tech Stack:**

* Spring Boot 4.1.2 starters: `oauth2-authorization-server`, `security`, `thymeleaf`, `webmvc`, `validation`, `actuator`, `opentelemetry`, `jdbc`, `flyway`, `kafka`.
* `com.bograh.streaming:messaging` and `com.bograh.streaming:contracts` 0.1.0-SNAPSHOT.
* Testcontainers 2 (Postgres 18.6 and Kafka 4.4.0).

## Global Constraints

* Package root: `com.bograh.streaming.identity`. Artifact: `com.bograh.streaming:identity:0.1.0-SNAPSHOT`, jar `identity.jar`. Maven wrapper copied from `video/`.
* Port 8080. `server.servlet.context-path=/auth` (ADR-0119). `server.forward-headers-strategy=framework`.
* Issuer from `streaming.identity.issuer`, default `http://localhost:8081/auth`.
* Identity's session cookie is `IDENTITY_SESSION` with path `/auth`.
* Clients (ADR-0114). Both use the scopes `openid` and `profile` and require no consent.

  | Client | Type | Grants | Other settings |
  |---|---|---|---|
  | `gateway` | `client_secret_basic` | authorization code + PKCE, refresh token | redirect `{gateway}/login/oauth2/code/identity`; post-logout redirect `{gateway}/` |
  | `cli` | `none` | device code only | no refresh tokens |

* Tokens (ADR-0116):
  * the access token and the ID token live 5 min;
  * the refresh token lives 8 h, with `reuseRefreshTokens=false`;
  * the device code lives 10 min.
* Claims (ADR-0115): `sub` is the user ID (UUID). `roles` is a string array that is reloaded from `users` for every token.
* Signing (ADR-0121): a PKCS#8 PEM at `streaming.identity.signing-key.location`, with key ID `streaming.identity.signing-key.id`, and RS256.
* Users (ADR-0124):
  * The email is lower-cased and unique.
  * The display name has 1–50 characters.
  * The password has 12–128 characters and is hashed with the delegating encoder.
* Account API (ADR-0122):
  * The caller comes from the `X-User-Id` header.
  * Errors are RFC 9457 problem details.
  * Deletion hard-deletes the row and the user's `oauth2_authorization` rows.
* Topics: `identity.user-registered.v1`, `identity.user-details-changed.v1`, `identity.user-deleted.v1`, and `identity.user-state.v1` (compacted). All are keyed by user ID.
* Never stage or commit anything under `.superpowers/`.
* Spring Security 7 (Boot 4.1.2 uses 7.1.2) includes the authorization server:
  * configure it with `http.oauth2AuthorizationServer(server -> { http.securityMatcher(server.getEndpointsMatcher()); … })`. There is no static `OAuth2AuthorizationServerConfigurer.authorizationServer()` any more;
  * the configurers and `OAuth2AuthorizationServerConfiguration` live in `spring-security-config` (`org.springframework.security.config.annotation.web.configurers.oauth2.server.authorization` and `…web.configuration`);
  * the core types (`RegisteredClient`, settings, token customizers, `OAuth2ClientAuthenticationToken`) keep their `org.springframework.security.oauth2.server.authorization.*` packages;
  * the starter is `spring-boot-starter-security-oauth2-authorization-server`.
* The library fixes ID tokens at 30 minutes, so the roles customizer sets their `exp` to the access-token TTL.
* The Boot 4 notes in the phase 1b plan apply here as well:
  * Jackson 3 is `tools.jackson.*`;
  * `@AutoConfigureMockMvc` moved to `org.springframework.boot.webmvc.test.autoconfigure`;
  * Testcontainers 2 has new package names.

### Details this plan fixes (within the spec, no ADR needed)

* **Device-flow client authentication:** public device-flow clients authenticate with their `client_id` only, through a small converter and provider (`DeviceClientAuthenticationConverter` and `DeviceClientAuthenticationProvider`). This follows the Spring Authorization Server device-flow how-to.
* **Unknown users:** the roles customizer fails the token request with `invalid_grant` when the user no longer exists.
* **Registration:** a successful registration signs the user in and redirects to the saved request (for example, a pending authorize or device verification), or else to `/welcome`.

## Tasks

### Task 1: Contracts and topics

- [ ] Add `contracts/proto/streaming/identity/v1/user.proto` (spec §3.1).
- [ ] Add round-trip tests in Java and Go.
- [ ] Regenerate the Go code with `contracts/check.sh`.
- [ ] Add the four topics to `deploy/compose/kafka/topics.conf` (spec §3.2).

### Task 2: Module skeleton

- [ ] Add `identity/pom.xml`, the wrapper, `IdentityApplication`, `application.yaml`, `ClockConfiguration` and `IdentityProperties`.
- [ ] Add the test support: `Containers` (Postgres and Kafka), `IntegrationTest` and `KafkaTestSupport`.
- [ ] Tests use the dev signing key in `deploy/compose/identity/` (the property's default), like Video's tests use `deploy/compose/seaweedfs/s3.json`.
- [ ] Add `ApplicationStartsTest`: the `users`, `oauth2_authorization`, `outbox_events` and `processed_events` tables exist.

### Task 3: Users

- [ ] Add `V1__users.sql`, `UserRecord`, `UserRepository` (insert, find by ID or email, versioned update, delete) and `Roles`.
- [ ] Add `UserService`: register, update (no-op aware), delete. Each writes its events in the same transaction.
- [ ] Add `UserEventWriter` and `UserMessages`: the events, the state record and the tombstone.
- [ ] Tests: the repository; the service events on Kafka (registered, details-changed, deleted plus tombstone); a duplicate email gets 409; a no-op patch keeps the version.

### Task 4: Authorization server

- [ ] Add `V2__oauth2_authorization.sql` (the standard schema on Postgres).
- [ ] Add `SigningKeys` (PEM to `RSAKey` with the key ID), `JWKSource` and `JwtDecoder`.
- [ ] Add a `RegisteredClientRepository` built from properties, `AuthorizationServerSettings` with the issuer, and the JDBC authorization and consent services.
- [ ] Add `RolesTokenCustomizer`.
- [ ] Add the device client authentication converter and provider.
- [ ] Add the security filter chains (spec §4.7) and `AccountUserDetailsService`.
- [ ] Tests:
  * discovery shows the issuer and endpoints;
  * the JWKS has the configured `kid`;
  * auth code + PKCE with MockMvc gives a token with `sub` and `roles`;
  * refresh rotation, and the old refresh token is rejected;
  * the device flow: authorize, verify as a logged-in user, then the token;
  * a role change shows up in the refreshed token.

### Task 5: Pages

- [ ] Add the Thymeleaf templates: `login`, `register`, `activate`, `activated`, `welcome`. Add `auth.css`.
- [ ] Add `PageController` and `RegistrationController` (validation, auto-login).
- [ ] Tests:
  * the login page renders;
  * a bad password gets an error;
  * registration validation (email, length, mismatch, duplicate);
  * registration signs the user in and redirects;
  * the activate page renders.

### Task 6: Account API and admin seed

- [ ] Add `AccountController` (GET, PATCH, DELETE `/account`), `ApiExceptionHandler` and `AuthorizationCleaner`.
- [ ] Add `AdminSeeder`, an `ApplicationRunner`.
- [ ] Tests:
  * the missing header gets 401;
  * the unknown user gets 404;
  * PATCH changes the user and writes the event;
  * PATCH with a taken email gets 409;
  * DELETE writes the event and the tombstone, removes the authorizations, and makes refresh fail;
  * the seed is created once and never promotes an existing user.

### Task 7: Image, compose, CI and docs

- [ ] Add `identity/Dockerfile` and `identity/README.md`.
- [ ] Add a compose `identity` service under the `apps` profile, with the dev key in `deploy/compose/identity/`. Add it to `up.sh --apps` and the compose README.
- [ ] Add `.github/workflows/identity.yml`.
- [ ] Add `TopicsManifestTest`.

## Building and running tests

    (cd contracts/java && ./mvnw -B -q install -DskipTests)
    (cd libs/java/messaging && ./mvnw -B -q install -DskipTests)
    cd identity && ./mvnw -B verify
