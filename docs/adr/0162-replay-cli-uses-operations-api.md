---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# The replay CLI is a client of the Operations API, signed in with the device flow

## Context and Problem Statement

The replay CLI and the Operations API share one Go replay component (ADR-0056, ADR-0057), and replays are tied to an admin (ADR-0058). Does the CLI write to Kafka itself, or go through the API?

## Considered Options

* Through the Operations API
* Directly to Kafka
* Both, with direct access as a local break-glass

## Decision Outcome

Chosen option: "Through the Operations API". Bernard accepted the recommendation.

* The CLI signs in with the device authorization grant (ADR-0114) and calls `/admin/**` through the gateway, which enforces the `admin` role.
* The admin recorded in replay headers comes from the validated token, never from a flag.
* This refines ADR-0056: the shared component runs only inside Operations.

### Consequences

* Good, because there is one authorization and audit path, and attribution can't be forged
* Bad, because replays need the gateway, Identity and Operations to be up
