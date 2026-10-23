---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Flyway manages schema migrations in the Spring services; the messaging library migrates its own tables separately

## Context and Problem Statement

The Spring services own relational schemas (ADR-0022), and the Java messaging library (ADR-0073) needs its own tables: the outbox (ADR-0034, ADR-0084) and the inbox (ADR-0085). No migration tool has been chosen. Which tool manages schemas, and how does the library's schema coexist with each service's?

## Decision Drivers

* Plain, reviewable SQL
* Idiomatic with Spring Boot
* The library's migrations must not collide with a service's version numbers

## Considered Options

* Flyway
* Liquibase
* Hibernate `ddl-auto`

## Decision Outcome

Chosen option: "Flyway".

* Each Spring service keeps its migrations in `classpath:db/migration` (Spring Boot's default), applied at startup.
* The messaging library ships its migrations in `classpath:db/messaging-migration` (deliberately **outside** `db/migration`, because Flyway scans locations recursively) and applies them at startup with its own Flyway run and its own history table, `flyway_schema_history_messaging`. Library and service version numbers therefore never collide, and the library can add migrations without out-of-order problems.
* The Go services' migration tool is decided with the Go library (plan 0c).

### Consequences

* Good, because migrations are versioned plain SQL.
* Good, because the library's schema evolves independently of each service's.
* Bad, because each service database has two Flyway history tables.
* Neutral, because the library's migration must run before any outbox or inbox use (it runs during application startup).

## Pros and Cons of the Options

### Flyway

* Good, because it's simple and idiomatic.
* Bad, because rollback scripts are not built in (rarely used).

### Liquibase

* Good, because it supports rollback and is database-agnostic.
* Bad, because it's more ceremony than needed.

### `ddl-auto`

* Good, because there's nothing to write.
* Bad, because it isn't migrations and can't manage library tables safely.
