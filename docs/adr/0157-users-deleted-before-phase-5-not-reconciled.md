---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Users deleted before Video handles user deletion are not reconciled

## Context and Problem Statement

Video's `user-deleted` consumer arrives in phase 5 (ADR-0126). A user deleted more than 7 days earlier has no event left to read (ADR-0078), and Identity keeps no record of deleted accounts (ADR-0122). What happens to their videos?

## Considered Options

* Accept the gap and document it
* A one-off reconciliation against `identity.user-state.v1`
* Re-publish `user-deleted` by hand

## Decision Outcome

Chosen option: "Accept the gap and document it". Bernard accepted the recommendation.

Only local data is affected. The phase 5 spec notes that videos of users deleted before the consumer first ran are kept.

### Consequences

* Good, because there's nothing to build, and no risk of deleting phase 1 stub owners' videos
* Bad, because some local videos have owners that no longer exist
