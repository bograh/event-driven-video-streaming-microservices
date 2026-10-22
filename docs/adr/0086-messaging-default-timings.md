---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# Default timing values for messaging plumbing

## Context and Problem Statement

ADR-0034, ADR-0036, ADR-0038, ADR-0081, ADR-0082, ADR-0084 and ADR-0085 left numeric values open. The Java and Go messaging libraries (ADR-0073) need defaults. Which values do they use?

## Decision Drivers

* Easy to observe locally; forgiving of brief blips
* Blocking retries stay far within `max.poll.interval.ms` (ADR-0036)
* Short `SKIP LOCKED` transactions (ADR-0081)
* Every value configurable per service

## Considered Options

* The defaults below, as a starting point tuned with observability (ADR-0068)
* Per-service values decided now

## Decision Outcome

Chosen option: "The defaults below", accepted by the decision-maker.

| Area | Setting | Default |
|---|---|---|
| Consumer retries | Backoff | Exponential: 500 ms initial, ×2, max 10 s, ±20% jitter |
| | Max attempts | 5 (≈ 15 s total), then DLT |
| Circuit breaker (per dependency) | Opens when | ≥ 50% failures over the last 20 calls (minimum 10 calls), or calls slower than 5 s |
| | Open duration | 30 s, then 3 trial calls in half-open |
| Outbox | Sweep interval / grace period | 5 s / rows older than 10 s |
| | Batch size | 100 rows |
| | Async publish executor | 4 threads, queue capacity 1,000 |
| | Purge | Hourly; sent rows older than 3 days |
| Producer | `delivery.timeout.ms` / `request.timeout.ms` | 30 s / 10 s |
| Inbox | Purge | Daily; rows older than 35 days |

Both libraries expose these as configuration with these defaults. Service-specific values (e.g. the transcode job timeout, watchdog threshold) are decided with each service.

### Consequences

* Good, because both languages start from the same values.
* Good, because the values are visible and tunable.
* Neutral, because production values may differ and are revisited with real metrics.

## Pros and Cons of the Options

### Shared defaults

* Good, because they're consistent and simple to start with.
* Bad, because they're not tuned per workload yet.

### Per-service values now

* Good, because they're tailored.
* Bad, because they'd be guesses without running services.
