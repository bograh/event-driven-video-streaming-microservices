---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Engagement and Analytics are reached as sub-resources of `/videos/{id}`

## Context and Problem Statement

How are Engagement and Analytics reached through the gateway? Today all of `/videos/**` goes to Video, and anonymous view reports must be allowed (ADR-0052).

## Considered Options

* Sub-resources of `/videos/{id}`
* Service prefixes such as `/engagement/…` and `/analytics/…`

## Decision Outcome

Chosen option: "Sub-resources of `/videos/{id}`". Bernard accepted the recommendation.

* `/videos/{id}/views`, `/videos/{id}/likes`, `/videos/{id}/comments/**` and `/videos/{id}/engagement` (counts, plus `likedByMe` when signed in) route to Engagement. `/videos/{id}/stats` routes to Analytics. Everything else under `/videos/**` still routes to Video.
* The more specific routes are matched first. `POST /videos/{id}/views` and the public reads (ADR-0075) are permitted without login; the gateway still forwards identity when a credential is present (ADR-0115).
* Like and comment writes are content-creating routes for the `email_verified` check (ADR-0136).

### Consequences

* Good, because the API is shaped by resource, not by service, which the SPA (phase 6) uses directly
* Bad, because route order and permit rules at the gateway get more involved
