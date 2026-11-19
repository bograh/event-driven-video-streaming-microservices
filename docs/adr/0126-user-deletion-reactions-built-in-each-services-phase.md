---
status: accepted
date: 2026-11-19
decision-makers: Bernard Ograh
---

# Each service's reaction to user deletion is built in the phase that builds the service

## Context and Problem Statement

Identity publishes `identity.user-deleted.v1` when an account is deleted (ADR-0122), and every service deletes its own data for that user (ADR-0066). Nothing consumes the topic yet. ADR-0072 puts the user-deletion cascade in phase 5. Should each service's own reaction wait for phase 5, or be built with the service?

## Considered Options

* Build each reaction in the service's own phase
* Build every reaction in phase 5

## Decision Outcome

Chosen option: "Build each reaction in the service's own phase". Bernard accepted the recommendation.

* Notification's `user-deleted` consumer is built in phase 3, and Engagement's in phase 4. Each phase tests its own service's reaction.
* Phase 5 adds Video's `user-deleted` consumer and the cross-service cascade end-to-end test.
* This amends the phase 3 to 5 contents in ADR-0072 and spec §12.

### Consequences

* Good, because each service's deletion logic is written while the service is being designed, and its schema is shaped for it from the start
* Good, because phases 3 and 4 aren't reopened in phase 5
* Bad, because phases 3 and 4 get bigger
* Neutral, because the full cascade still can't be tested end to end until phase 5
