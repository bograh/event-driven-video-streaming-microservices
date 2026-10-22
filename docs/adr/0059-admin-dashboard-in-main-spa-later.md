---
status: accepted
date: 2026-10-22
decision-makers: Bernard Ograh
---

# The admin dashboard is an admin section of the main SPA, built later

## Context and Problem Statement

The replay API in Operations (ADR-0056, ADR-0057) is meant to be called from an admin dashboard, with access limited to the `admin` role (ADR-0058). The user-facing SPA is built later (ADR-0018). What is the admin dashboard, where does it live, and when is it built?

## Decision Drivers

* One frontend, one build and one login where possible
* Reuse the BFF session auth path already designed (ADR-0028)
* Replay must be usable before any dashboard exists

## Considered Options

* An admin section inside the main SPA
* A separate admin SPA
* Server-rendered pages in Operations (Go templates + htmx)
* No custom dashboard: Kafka UI plus the CLI

## Decision Outcome

Chosen option: "An admin section inside the main SPA", built later together with or after the SPA.

* The dashboard is a lazily loaded `/admin` route area in the main SPA, shown only to users with the `admin` role. It uses the BFF session; the server (gateway and Operations) enforces access, the SPA only hides the menu.
* Until it exists, replay is done with the CLI (ADR-0056) using a bearer token for an admin user.
* The Operations API is designed and built first, so the dashboard only adds a UI on top of it.

### Consequences

* Good, because there is one frontend, one build and one login.
* Good, because no new auth wiring is needed.
* Good, because building the API first keeps the UI thin.
* Bad, because there is no graphical replay until the SPA exists.
* Neutral, because admin code ships in the main SPA bundle, lazily loaded; it holds no secrets, since access is enforced server-side.

## Pros and Cons of the Options

### Admin section inside the main SPA

* Good, because it reuses the SPA, its build and its session.
* Bad, because it waits for the SPA.

### Separate admin SPA

* Good, because it's isolated and could be built earlier.
* Bad, because it's a second frontend project with its own build and auth wiring.

### Server-rendered pages in Operations

* Good, because it's small and available early.
* Bad, because it's a different UI technology, and Operations would handle session and CSRF details the BFF otherwise owns.

### Kafka UI plus the CLI

* Good, because there's nothing to build.
* Bad, because the replay API would have no front end.
