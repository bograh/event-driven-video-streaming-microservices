---
status: accepted
date: 2026-10-23
decision-makers: Bernard Ograh
---

# pgx v5 and goose for Postgres access and migrations in the Go services

## Context and Problem Statement

ADR-0087 left the Go migration tool to plan 0c. The Go library and services need a Postgres driver and a migration tool. As in ADR-0087, the library's migrations need their own history table. This is supporting tech, so the decision is kept shallow.

## Decision Drivers

* Plain SQL migrations that can be embedded in the binary
* A custom history table for the library
* An idiomatic, well-maintained driver

## Considered Options

* pgx v5 and goose
* pgx v5 and golang-migrate
* pgx v5 and tern

## Decision Outcome

Chosen option: "pgx v5 and goose". Bernard accepted the recommendation.

* Database access uses `pgxpool`.
* Migrations are SQL files embedded with `go:embed` and applied at startup with goose's provider API.
* The library uses its own history table, `goose_db_version_messaging`. Services keep goose's default table.
* The service's migrations run before the library's (ADR-0088).

### Consequences

* Good, because migrations are plain embedded SQL, and the library's versions never collide with a service's.
* Bad, because goose runs on `database/sql`, so migrations use pgx's `stdlib` adapter rather than the pool.
