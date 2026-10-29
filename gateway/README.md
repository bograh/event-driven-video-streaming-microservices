# gateway

The edge gateway (specs `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §6 and
`2026-10-29-phase-2-identity-and-auth-design.md` §5): Spring Cloud Gateway (WebFlux) on Spring Boot 4.0 and
Spring Cloud 2025.1 (ADR-0106). It listens on port 8081.

## Routes

| Path | Target |
|---|---|
| `/auth/**` | Identity (`streaming.gateway.auth.identity-uri`), path unchanged, behind the `identity` breaker (ADR-0119) |
| `/videos/**`, `/me/videos/**` | Video (`streaming.gateway.video-uri`), behind the `video` breaker |
| `/login`, `/logout`, `/login/oauth2/code/identity` | the gateway's own browser login (ADR-0123) |
| `/media/{videoId}/**` | GET/HEAD streamed from the `media` bucket (ADR-0049), behind the `media` breaker |
| `/dev/player?video={id}` | the HLS test player, dev profile only (ADR-0100) |

* **Breakers (ADR-0110):** ADR-0086 defaults, a 10 s time limit, and 5xx/timeouts/connection errors counted. There are no retries, and the `/media` storage client has the AWS SDK retries turned off too. A failure or open breaker answers `503` problem+json with `Retry-After: 30`.
* **/media (ADR-0111):** `Range` and conditional requests are passed through. `.m3u8` gets `Cache-Control: no-cache`, everything else `public, max-age=3600`. The path must be a lower-case video UUID followed by one or more plain segments (`[A-Za-z0-9][A-Za-z0-9._-]*`). Anything else, including `.`, `..`, empty segments, `%`-escapes and backslashes, gets 400. Missing objects get 404 and unsatisfiable ranges 416. Methods other than GET and HEAD get 405 with `Allow: GET, HEAD`.

## Authentication

Two paths end in one validated identity (ADR-0028):

* **Bearer:** `Authorization: Bearer <JWT>` from Identity's `cli` client (ADR-0114). The gateway checks the signature (Identity's JWKS), the issuer, the expiry and that `aud` is a bearer client.
* **BFF session:** `GET /login?returnTo=/path` starts the authorization code + PKCE flow with Identity. Tokens stay in the `SESSION` (Redis, 30 min idle) and never reach the browser. On every request the session's access token is refreshed if it has expired. If Identity rejects the refresh, the session ends with 401; if Identity is unreachable, the request gets 503. `POST /logout` also ends the session at Identity.

Both paths forward `X-User-Id` (`sub`) and `X-User-Roles` (the `roles` claim, comma-separated) after stripping any client-sent `X-User-*` header (ADR-0017, ADR-0115).

| Rule | Behaviour |
|---|---|
| Public | `GET`/`HEAD` on `/videos/**` and `/media/**`; `/auth/**` except `/auth/account/**`; health |
| Admin | `/admin/**` needs the `admin` role (ADR-0058); 404 until Operations exists |
| Everything else | authenticated; `401` problem+json, never a redirect (ADR-0123); wrong role `403` |
| Cookie + bearer | `400` before authentication (ADR-0117) |
| CSRF | unsafe session requests send the `XSRF-TOKEN` cookie value in `X-XSRF-TOKEN` (ADR-0118); bearer requests and Identity's own pages are exempt |

`DevProfileGuardTest` fails the build if a dev-only bean (today, the player) can load outside the dev profile.

## Run

    ./mvnw -B verify                                         # Docker needed (SeaweedFS and Redis via Testcontainers)
    ./mvnw spring-boot:run -Dspring-boot.run.profiles=dev    # against deploy/compose/up.sh
    docker build -f gateway/Dockerfile .                     # from the repository root

## Settings

| Property | Default |
|---|---|
| `streaming.gateway.video-uri` | `http://localhost:8080` |
| `streaming.gateway.media.endpoint` / `access-key` / `secret-key` / `bucket` | `http://localhost:8333` / `devaccesskey` / `devsecretkey` / `media` |
| `streaming.gateway.resilience.timeout` | `10s` (ADR-0110) |
| `streaming.gateway.auth.issuer` | `http://localhost:8081/auth` (ADR-0119) |
| `streaming.gateway.auth.identity-uri` | `http://localhost:8080` (back channel; compose: `http://identity:8080`) |
| `streaming.gateway.auth.client-id` / `client-secret` | `gateway` / `dev-gateway-secret` (dev-only) |
| `streaming.gateway.auth.bearer-audiences` | `cli` |
| `spring.data.redis.host` / `port` | `localhost` / `6380` |
| `server.reactive.session.cookie.secure` | unset (off for local HTTP); turn on behind HTTPS |
