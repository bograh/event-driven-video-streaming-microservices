---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Architecture first, then phased delivery

## Context and Problem Statement

The scope (ADR-0002) covers nine capabilities. If we design and build everything at once, we risk never getting anything working end to end. If we build with no overall design, later phases may force rework of earlier ones.

## Considered Options

* Architecture first, then phased delivery
* Core pipeline only, then grow
* Design everything in detail up front

## Decision Outcome

Chosen option: "Architecture first, then phased delivery". We first decide the system-wide architecture: service boundaries, event backbone, data ownership, language split, infrastructure-as-code and local development. After that, each delivery phase gets its own detailed spec, plan and build cycle.

### Consequences

* Good, because cross-cutting decisions are made once, consistently
* Good, because each phase delivers something that runs and can be tested
* Bad, because there is some up-front design effort before any code is written

## Pros and Cons of the Options

### Core pipeline only, then grow

* Good, because it gets to running code fastest
* Bad, because later capabilities (auth, engagement) may force changes to earlier boundaries and contracts

### Design everything in detail up front

* Good, because it gives the most complete picture
* Bad, because feedback from running code comes latest, and the detailed specs may go stale before they are built
