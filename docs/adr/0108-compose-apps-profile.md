---
status: accepted
date: 2026-10-26
decision-makers: Bernard Ograh
---

# Application services join the compose stack under an opt-in `apps` profile

## Context and Problem Statement

Phase 1d adds `video`, `transcoder`, `thumbnailer` and `gateway` to the local compose stack (spec 2026-10-23 §7). Until now `deploy/compose/up.sh` started only infrastructure, and services were run from the IDE against it. Should the application services always start with the stack?

## Considered Options

* An opt-in compose profile, `apps`
* Always started by `up.sh`

## Decision Outcome

Chosen option: "An opt-in compose profile, `apps`". Bernard accepted the recommendation.

* The four services carry `profiles: [apps]`. `up.sh` stays infra-only, and `up.sh --apps` also builds and starts them.
* The end-to-end script and its CI workflow use `--apps`. The `compose` smoke workflow stays infra-only.
* Only the gateway publishes a host port (8081). The other services stay on the internal network (ADR-0017).

### Consequences

* Good, because a service run from the IDE doesn't compete with a container for its consumer group
* Good, because the infra smoke test doesn't build four images
* Bad, because there's one more flag to remember

## Other options

Always started: one command starts everything, but every `up.sh` builds four images, and running a service from the IDE means stopping its container first.
