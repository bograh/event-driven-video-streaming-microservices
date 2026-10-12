---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Project purpose is learning

## Context and Problem Statement

We are building an event-driven video streaming backend with Spring Boot, Go, AWS S3 and AWS Lambda. Who the system is for determines how we trade off realism, cost, operational effort and polish.

## Considered Options

* Learning / portfolio
* Production product
* Prototype / MVP

## Decision Outcome

Chosen option: "Learning / portfolio".

### Consequences

* Good, because when options are close we favour the one with more learning value, such as exposure to event-driven patterns, AWS services and polyglot services
* Good, because cost is a first-class constraint (see ADR-0004)
* Bad, because production concerns such as high availability, multi-region and compliance are out of scope unless chosen explicitly later
