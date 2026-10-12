---
status: accepted
date: 2026-10-12
decision-makers: Bernard Ograh
---

# Use MADR to record architecture decisions

## Context and Problem Statement

This project involves many architecture decisions: services, messaging, storage, AWS usage and more. We need a lightweight, version-controlled way to record each decision, the alternatives considered, and why we picked the one we did.

## Decision Drivers

* Keep the reasoning, not just the outcome, so the project stays useful for learning
* Live next to the code and be reviewable in Git
* Low ceremony

## Considered Options

* MADR (Markdown Architectural Decision Records)
* Michael Nygard's ADR format
* Y-statements in a single log file
* Custom template

## Decision Outcome

Chosen option: "MADR", because it records the options we considered and their pros and cons, which is the most valuable part when looking back.

ADRs are stored in `docs/adr/NNNN-<slug>.md`, numbered sequentially, and committed to this repository. Accepted ADRs are not rewritten; to change a decision, write a new ADR that supersedes the old one.

### Consequences

* Good, because rejected alternatives and the reasons are preserved
* Bad, because each record takes more effort to write than with Nygard or Y-statements

## Pros and Cons of the Options

### MADR

* Good, because it has an explicit "considered options" section with pros and cons for each
* Good, because it is a widely used, well-documented template
* Bad, because it is more verbose

### Nygard

* Good, because it is minimal and fast to write
* Bad, because rejected alternatives are often left out

### Y-statements

* Good, because each decision is a single line
* Bad, because there is too little detail for learning purposes

### Custom template

* Bad, because it means reinventing a solved problem
