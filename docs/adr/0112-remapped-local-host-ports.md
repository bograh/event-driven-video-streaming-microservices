---
status: accepted
date: 2026-10-27
decision-makers: Bernard Ograh
---

# The local stack publishes Postgres, OTLP and Kafbat on 1xxxx host ports

## Context and Problem Statement

The compose stack published Postgres on host port 5432, Grafana LGTM's OTLP receivers on 4317/4318, and Kafbat UI on 8080. Other local stacks on the development machine already hold these ports: another project's Postgres, a Jaeger collector and an IDE-run Spring app. The stack then cannot start. ADR-0108 (apps profile) and the phase 1d end-to-end test need it to start reliably.

## Considered Options

* Remap the clashing host ports
* Stop other stacks before starting this one

## Decision Outcome

Chosen option: "Remap the clashing host ports". Bernard chose it on 2026-10-27.

| Component | Host port before | Host port now | Inside the network (unchanged) |
|---|---|---|---|
| PostgreSQL | 5432 | **15432** | `postgres:5432` |
| LGTM OTLP gRPC / HTTP | 4317 / 4318 | **14317 / 14318** | `lgtm:4317` / `lgtm:4318` |
| Kafbat UI | 8080 | **18080** | `kafbat-ui:8080` |

* The defaults for running a service from the IDE follow the host ports. Video and the gateway use `jdbc:postgresql://localhost:15432/…` and `http://localhost:14318/…`, and Media Processing uses `DATABASE_URL` `…@localhost:15432/media`.
* This follows the earlier remaps of Redis (6380) and Mailpit SMTP (2525).

### Consequences

* Good, because the stack starts next to other local stacks
* Good, because a service run from the IDE on 8080 (Video's port) no longer clashes with Kafbat
* Bad, because the host ports are no longer the well-known defaults, so tools must be pointed at them (e.g. `psql -p 15432`)

## Other options

Stopping other stacks: no repo change, but every start of this stack would depend on what else happens to be running.
