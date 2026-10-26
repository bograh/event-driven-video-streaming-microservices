# gateway

The edge gateway (spec `docs/superpowers/specs/2026-10-23-phase-1-video-pipeline-design.md` §6): Spring
Cloud Gateway (WebFlux) on Spring Boot 4.0 and Spring Cloud 2025.1 (ADR-0106). It listens on port 8081.

## Routes

| Path | Target |
|---|---|
| `/videos/**`, `/me/videos/**` | Video (`streaming.gateway.video-uri`), behind the `video` breaker |
| `/media/{videoId}/**` | GET/HEAD streamed from the `media` bucket (ADR-0049), behind the `media` breaker |
| `/dev/player?video={id}` | the HLS test player, dev profile only (ADR-0100) |

* **Breakers (ADR-0110):** ADR-0086 defaults, a 10 s time limit, and 5xx/timeouts/connection errors counted. There are no retries, and the `/media` storage client has the AWS SDK retries turned off too. A failure or open breaker answers `503` problem+json with `Retry-After: 30`.
* **/media (ADR-0111):** `Range` and conditional requests are passed through. `.m3u8` gets `Cache-Control: no-cache`, everything else `public, max-age=3600`. The path must be a lower-case video UUID followed by one or more plain segments (`[A-Za-z0-9][A-Za-z0-9._-]*`). Anything else, including `.`, `..`, empty segments, `%`-escapes and backslashes, gets 400. Missing objects get 404 and unsatisfiable ranges 416. Methods other than GET and HEAD get 405 with `Allow: GET, HEAD`.

## Identity

Client `X-User-*` headers are always stripped (ADR-0017). Under the `dev` profile, a stub adds
`X-User-Id` and `X-User-Roles`:

| `X-Dev-User` | Identity sent |
|---|---|
| absent | `dev-user-1` / `user` |
| `dev-user-2` | `dev-user-2` / `user` |
| `dev-admin` | `dev-admin` / `user,admin` |
| `none` | no identity (anonymous) |

`DevProfileGuardTest` fails the build if a dev-only bean can load outside the dev profile.

## Run

    ./mvnw -B verify                                         # Docker needed (SeaweedFS via Testcontainers)
    ./mvnw spring-boot:run -Dspring-boot.run.profiles=dev    # against deploy/compose/up.sh
    docker build -f gateway/Dockerfile .                     # from the repository root

## Settings

| Property | Default |
|---|---|
| `streaming.gateway.video-uri` | `http://localhost:8080` |
| `streaming.gateway.media.endpoint` / `access-key` / `secret-key` / `bucket` | `http://localhost:8333` / `devaccesskey` / `devsecretkey` / `media` |
| `streaming.gateway.resilience.timeout` | `10s` (ADR-0110) |
| `streaming.gateway.dev-identity.default-user` / `users` | see `application-dev.yaml` |
