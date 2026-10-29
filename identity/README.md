# identity

The Identity service (spec `docs/superpowers/specs/2026-10-29-phase-2-identity-and-auth-design.md` §4):
users and roles, and an OAuth2/OIDC authorization server built with Spring Authorization Server
(ADR-0015). Everything is served under the `/auth` context path, the path the gateway routes to it
(ADR-0119).

## Run the tests

Docker must be running (Testcontainers starts Postgres and Kafka).

    (cd contracts/java && ./mvnw -B -q install -DskipTests)
    (cd libs/java/messaging && ./mvnw -B -q install -DskipTests)
    cd identity && ./mvnw -B verify

## Run locally

Start the stack (`deploy/compose/up.sh`), then `./mvnw spring-boot:run`. The defaults point at the
compose host ports and the dev signing key in `deploy/compose/identity/`. The image:
`docker build -f identity/Dockerfile .` from the repository root.

## OAuth2 and OIDC

The issuer is `streaming.identity.issuer` (default `http://localhost:8081/auth`), so discovery is at
`/auth/.well-known/openid-configuration`.

| Client | Type | Grants | Used by |
|---|---|---|---|
| `gateway` | confidential, `client_secret_basic` | authorization code + PKCE, refresh token (rotated) | the gateway's BFF session |
| `cli` | public | device code (no refresh tokens), scope `profile` only | API tools, scripts, the end-to-end test |

Access and ID tokens live 5 minutes and refresh tokens 8 hours (ADR-0116). Tokens are RS256 JWTs whose
`sub` is the user ID and whose `roles` claim lists the user's roles (ADR-0115).

A device-flow session from a shell:

    curl -s -d client_id=cli -d scope=profile http://localhost:8081/auth/oauth2/device_authorization
    # open verification_uri_complete in a browser, sign in, then poll:
    curl -s -d grant_type=urn:ietf:params:oauth:grant-type:device_code -d client_id=cli \
         -d device_code=<device_code> http://localhost:8081/auth/oauth2/token

## Pages

`/auth/login`, `/auth/register` (self sign-up, ADR-0113), `/auth/activate` (device code entry) and
`/auth/activated`. Logins are by email; passwords have 12 to 128 characters (ADR-0124).

## Account API

The caller comes from the gateway's `X-User-Id` header (ADR-0017). Errors are RFC 9457 problem details.

| Method and path | Result |
|---|---|
| `GET /auth/account` | `{id, email, displayName, roles}` |
| `PATCH /auth/account` | changes `email` and/or `displayName`; 409 if the email is taken |
| `DELETE /auth/account` | 204; deletes the user and their OAuth2 authorizations |

## Events

Every change writes its event and the full state (`identity.user-state.v1`, compacted) through the
outbox: `identity.user-registered.v1`, `identity.user-details-changed.v1` and `identity.user-deleted.v1`.
A deletion writes a tombstone on the state topic (ADR-0064, ADR-0065, ADR-0122).

## Configuration

| Property | Default |
|---|---|
| `streaming.identity.issuer` | `http://localhost:8081/auth` |
| `streaming.identity.signing-key.location` / `.id` | `file:../deploy/compose/identity/dev-signing-key.pem` / `dev-1` (dev-only) |
| `streaming.identity.gateway.client-secret` | `dev-gateway-secret` (dev-only) |
| `streaming.identity.gateway.redirect-uri` | `http://localhost:8081/login/oauth2/code/identity` |
| `streaming.identity.admin.email` / `.password` | unset: no admin is seeded |
