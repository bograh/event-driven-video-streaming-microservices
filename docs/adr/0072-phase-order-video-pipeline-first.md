---
status: accepted (user-deletion reactions moved into phases 3 and 4 by ADR-0126)
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Phase order: foundations, then the video pipeline with stubbed identity, then Identity

## Context and Problem Statement

ADR-0003 chose architecture first, then phased delivery, with a spec, plan and build cycle per phase. Services read identity only from headers forwarded by the gateway (ADR-0017), so identity can be stubbed at the gateway early. In what order are the phases built?

## Decision Drivers

* Reach the core Kafka patterns (outbox, choreography, paused partitions, version guard) early
* Every phase delivers something that runs and can be tested
* Avoid reworking services when real auth arrives
* The stub must never reach a deployed environment

## Considered Options

* Video pipeline first, with stubbed identity
* Identity first, then the video pipeline
* A thin vertical slice through all services first

## Decision Outcome

Chosen option: "Video pipeline first, with stubbed identity".

| Phase | Contents |
|---|---|
| 0. Foundations | Compose stack (Kafka, Postgres, SeaweedFS, Redis, Mailpit, Grafana LGTM, Kafbat UI); contracts and `buf`; CI skeleton; outbox and consumer libraries in Java and Go; SeaweedFS compatibility spike (ADR-0008); Java/Go murmur2 partition test |
| 1. Video pipeline | Video, transcoder and thumbnailer; upload → READY/FAILED; watchdog; deletion and storage cleanup; `/media` playback route; an HLS test player. The gateway injects stub identity headers |
| 2. Identity and auth | Identity (Spring Authorization Server), both auth paths (ADR-0028), roles (ADR-0058), user events and state topics (ADR-0064, ADR-0065); the stub is removed |
| 3. Notification | Email, inbox, SSE, broadcast fan-out |
| 4. Engagement and Analytics | Likes, comments, views, counts |
| 5. Operations and hardening | Replay CLI and API, user-deletion cascade, full failure-scenario suite |
| 6. SPA | User app plus the admin section (ADR-0059) |
| 7. AWS | Infrastructure-as-code and deployment, decided in that phase |

**Stub identity rules:** the gateway injects identity headers from configuration only under a dev-only profile; that profile isn't available in any deployed configuration, and a test fails the build if the stub is enabled outside it. Phase 2 removes it.

Each phase gets its own spec and plan (ADR-0003). Unit, integration and failure tests are written within each phase for what it builds (ADR-0070); phase 5 completes the cross-service failure suite.

### Consequences

* Good, because the core event-driven patterns are built and tested in phase 1.
* Good, because replacing the stub needs no service changes; only the gateway changes.
* Bad, because phase 1 has no real users, so ownership checks use fake identities.
* Bad, because the stub is a risk if misconfigured; it's mitigated by the dev-only profile and a build-time test.
* Neutral, because the SPA comes late; until then, APIs are exercised with HTTP clients and tests, and playback with the HLS test player.

## Pros and Cons of the Options

### Video pipeline first

* Good, because the core Kafka learning comes first at no rework cost.
* Bad, because it relies on a stub that must never ship.

### Identity first

* Good, because every phase is real from the start.
* Bad, because the most complex supporting piece (OAuth with two auth paths) delays all Kafka learning.

### Thin vertical slice first

* Good, because the whole flow is visible early.
* Bad, because every service is reopened in every phase.
