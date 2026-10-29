---
status: accepted
date: 2026-10-29
decision-makers: Bernard Ograh
---

# Identity's login, registration and device pages are Thymeleaf pages

## Context and Problem Statement

Identity needs browser pages for login, registration (ADR-0113) and device-code approval (ADR-0114). The SPA arrives in phase 6 (ADR-0018).

## Considered Options

* Server-rendered Thymeleaf pages in Identity
* Spring Security's default pages, plus a minimal registration form
* A JSON API, with the pages rendered by the SPA later

## Decision Outcome

Chosen option: "Server-rendered Thymeleaf pages in Identity". Bernard accepted the recommendation.

* The pages are login, registration, device-code entry and device-code success. They are plain HTML forms with minimal CSS.
* Identity owns login. The SPA links to the gateway's `/login` (ADR-0123) and never renders a password form.

### Consequences

* Good, because login works before the SPA exists, and it stays on the authorization server, as OAuth expects
* Bad, because the login pages won't match the SPA's look unless they're styled to match later
